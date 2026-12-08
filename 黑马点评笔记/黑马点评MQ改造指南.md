# 黑马点评 MQ 改造指南（改造点①：Stream → RocketMQ + ④消费幂等）

> **工作方式**：代码你自己敲，本文每一段代码都带逐行注释 + 思想讲解。每改完一个文件就编译一次（IDEA `Ctrl+F9`），五个文件全改完再走第七节 E2E 验证。
> **前置状态**：Stream 版异步秒杀（ch7 终版）在跑；starter 2.3.6 兼容性今天已在独立小工程验证过（producer/consumer 收发全绿）。
> **只改 5 个文件**：pom.xml、application.yaml、seckill.lua、VoucherOrderServiceImpl.java（重写）、**新建** SeckillOrderListener.java。
> **不要一口气把改造点②③也做了**——①稳定跑通 E2E 后再开②（延时消息）和③（事务消息），后续指南分开写。

---

## 〇、整体思想（先读这个，5 分钟）

### 白话比喻

Stream 版 = **你自己开快递站**：自建消费组（幂等建组）、自己安排快递员（单线程 executor）、自己盯着"无人认领包裹栏"（handlePendingList）、自己签收（XACK）——任何一环出 bug 都是你的事。

RocketMQ 版 = **全交给顺丰**：你只做两件事——把包裹交给顺丰（syncSend），在家收件（@RocketMQMessageListener）。重投、死信、消息持久化全是顺丰（broker）的事。

### 改造后的三层结构

```
请求线程（seckillVoucher）                broker（虚拟机 4.9.8）         消费者线程（SeckillOrderListener）
─────────────────────────               ──────────────────────        ─────────────────────────────
1. Lua：资格判断+预扣库存 ──通过──┐
2. syncSend("seckill_order") ────→  seckill_order 主题存储  ────→  onMessage()：
3. 立即返回 orderId                                            ① setnx 幂等占坑
                                                              ② Redisson 锁（一人一单）
                                                              ③ createVoucherOrder（事务写库）
```

### 四个核心思想

1. **入队换姿势**：Stream 版把 XADD 写在 Lua 里，"判断通过"和"入队"原子完成；MQ 版 Lua 做不了发 RocketMQ，所以拆成"Lua 判断 → Java 发消息"两步。代价是两步之间有个极小的失败窗口（Lua 过了但应用崩了 → Redis 预扣了但消息没发出去）——这个窗口就是**改造点③事务消息**存在的意义，①先把基础版跑通，③来关窗口。
2. **proxy hack 整个消失**：Stream 版 `AopContext.currentProxy()` 存成员变量，是为了让"后台线程"能走事务代理调 createVoucherOrder（11-22 踩过赋值竞态）。MQ 版监听器是**独立的 Spring Bean**，它注入 `IVoucherOrderService` 再调用——天然就是代理调用，`@Transactional` 直接生效。坑是从结构上消灭的，不是修补的。
3. **at-least-once 必然带来重复**：RocketMQ 承诺"至少一次"投递（重试、Rebalance 都可能造成同一条消息来两次），所以消费端必须幂等。三层防线：setnx 短路重复消息 → Redisson 锁串行同用户 → DB count 一人一单兜底。这是改造点④。
4. **失败语义反转**：Stream 版消费失败 = 消息卡在 PendingList 打转，你得自己写 handlePendingList 兜；MQ 版消费失败 = **抛异常**，broker 自动按延迟梯度重投（默认 16 次），耗尽进死信队列 `%DLQ%消费者组名`——处理失败的正确姿势从"吞掉"变成"大声抛出去"。

---

## 一、pom.xml（加 1 个依赖）

**改哪**：`D:\Develop\code\hm-dianping\pom.xml`，找到 `aspectjweaver` 那个依赖（约 112 行），在它**后面**加：

```xml
<!-- MQ 改造：RocketMQ Boot 整合。
     版本必须 2.3.x：2.0.x（课程版）是 javax 时代，Boot3/jakarta 下跑不了；
     2.3.6 官方编译基线虽然是 Boot 2.7，但 jar 里同时带了 Boot3 的
     AutoConfiguration.imports 注册文件，Boot 3.3.5 能正常识别（已实测）。
     它传递依赖的 rocketmq-client 是 5.3.2，remoting 协议向下兼容 4.9.8 broker -->
<dependency>
    <groupId>org.apache.rocketmq</groupId>
    <artifactId>rocketmq-spring-boot-starter</artifactId>
    <version>2.3.6</version>
</dependency>
```

改完 **立即刷新 Maven**（IDEA 右侧 Maven 面板点刷新），确认依赖能拉下来（你的本地仓库在 `D:\Develop\Maven\maven-repository`，starter 今天已经下载过了，直接秒过）。

---

## 二、application.yaml（加 1 段配置）

**改哪**：`src\main\resources\application.yaml`，在 `mybatis-plus:` 之前（和 mybatis-plus、spring 平级，**别缩进到别的键下面**——AI 模块 D2 踩过 yaml 嵌套错位变死配置的坑）：

```yaml
# ==== MQ 改造：RocketMQ（虚拟机 4.9.8，systemd 自启，namesrv 端口 9876）====
rocketmq:
  name-server: 192.168.197.131:9876   # NameServer 地址，生产者消费者都靠它寻址 broker
  producer:
    group: hmdp-producer-group         # ⚠️ 必配！自动配置类要求 name-server 和 producer.group
                                       # 两个属性都在才创建 producer + RocketMQTemplate，
                                       # 缺 group 就没有模板 Bean，注入时直接报错（今天踩过）
```

---

## 三、seckill.lua（删 XADD 入队）

**改哪**：`src\main\resources\seckill.lua`。前面 1~25 行**一个字都不动**（库存判断、一人一单、预扣、记录用户全保留），只动最后的 3.5 段。

**删掉这三行**（原来的 3.5）：

```lua
-- 3.5.资格通过：发消息到 Stream 消息队列（XADD stream.orders * userId xx voucherId xx id xx）
--   消息入队放在 Lua 里 = 判断通过和消息发出原子完成，不会出现"判过了但消息没发出去"
redis.call('xadd','stream.orders','*','userId',userId,'voucherId',voucherId,'id',orderId)
```

**换成**：

```lua
-- 3.5.MQ 改造：Lua 只负责资格判断+预扣，入队交给 Java 发 RocketMQ（seckill_order 主题）
--   和 Stream 版的本质区别：XADD 写在 Lua 里时"判断通过"和"消息入队"是原子的；
--   现在拆成两步后，Lua 执行完到 syncSend 之间有个极小的失败窗口
--   （Lua 过了但应用崩了 → Redis 预扣了但消息没发出去 → 库存白扣）。
--   这个窗口由改造点③事务消息收口：half 消息 → 本地事务(执行Lua) → commit/rollback → 回查
--   ⚠️ 注意：orderId 参数（ARGV[3]）保留不用删——Lua 里虽然不再用 orderId 发消息，
--   但 Java 侧传参结构保持不变，以后事务消息版还会用到
return 0
```

> 小贴士：`orderId` 在 Lua 里现在没有实际用途了，但**参数别删**——删了 Java 调用处也得跟着改，多一处改动多一分出错面。改造点③（事务消息）会重新用到它。

---

## 四、VoucherOrderServiceImpl.java（重写）

**改哪**：`src\main\java\com\hmdp\service\impl\VoucherOrderServiceImpl.java`，**整个文件替换**成下面的版本。

**先看删除清单**（知道什么没了，比知道什么还在更重要）：

| 删掉的东西 | 为什么能删 |
|------|------|
| `VoucherOrderHander` 内部类（XREADGROUP 双循环） | 消费逻辑整体搬到新的 SeckillOrderListener，broker 托管拉取 |
| `handlePendingList()` | Stream 特有的"未 ACK 重捞"机制，MQ 的重投是 broker 自动做的 |
| `@PostConstruct init()`（幂等建组） | MQ 不需要自建消费组，注解里写 consumerGroup 就行 |
| `SECKILL_ORDER_EXECUTOR` 单线程池 | 不再需要自管消费线程 |
| `handleVoucherOrder()`（Redisson 锁那段） | 搬进监听器（逻辑不变，位置变了） |
| `proxy` 成员变量 + `AopContext.currentProxy()` | 监听器注入接口调用天然走代理，hack 失去存在意义 |
| `redissonClient` 字段 | 锁逻辑搬到监听器了，服务里没人用它了 |
| 一堆 import（stream.*、BeanUtil、Duration、AopContext、PostConstruct、Executors…） | 上面对应的代码没了 |
| 文件里两大段注释掉的旧代码（阻塞队列版、同步版） | 它们的历史价值已经在笔记 04~07 里，留着只会干扰阅读 |

**新版完整代码**（`createVoucherOrder` 和原来一字不差，其他都是新写法）：

```java
package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate; // MQ 改造：发送模板（自动配置创建，yaml 缺 group 它就不存在）
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections; // execute() 的 keys 参数要传空列表

/**
 * 秒杀订单服务 —— MQ 改造版（原 Stream 版备份见笔记 07 + 旧版代码已在改造前确认）。
 *
 * 职责瘦身：本类现在只管"资格判断 + 发消息"，
 * "锁 + 幂等 + 写库"全部搬到 com.hmdp.mq.SeckillOrderListener。
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    /**
     * 秒杀订单主题名。
     * broker 配了 autoCreateTopicEnable=true（12-02 装机时设的），首条消息发出时自动建主题，
     * 不用提前在控制台建。命名用下划线，别用特殊字符。
     */
    public static final String SECKILL_ORDER_TOPIC = "seckill_order";

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RocketMQTemplate rocketMQTemplate; // MQ 改造新增。原 redissonClient 字段删了：锁逻辑已搬去监听器

    /**
     * 秒杀资格判断 Lua 脚本（库存+一人一单+预扣，原子执行）。
     * 静态初始化块：脚本只加载一次，DefaultRedisScript 线程安全可复用。
     */
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua")); // resources 根目录下
        SECKILL_SCRIPT.setResultType(Long.class); // Lua 返回数字，映射成 Long
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        //1.拿当前登录用户（请求线程有上下文，能用 UserHolder；消费者线程不行）
        Long userId = UserHolder.getUser().getId();
        //2.生成全局订单 id（提前生成：它要塞进消息里带给消费者，消费者线程不再生成）
        long orderId = redisIdWorker.nextId("order");
        //3.执行 Lua：资格判断 + 预扣库存（0通过 / 1库存不足 / 2重复下单）
        //  和 Stream 版的区别：Lua 里已经没有 XADD 了，"入队"挪到下面第 5 步的 syncSend
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(), // KEYS 全空，参数全走 ARGV（和脚本写法对应）
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        int r = result.intValue();
        //4.资格不通过：直接返回，没预扣、没消息、不进数据库
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }
        //5.资格通过：组装订单消息，发 RocketMQ，异步下单
        //  只带三个字段（id/userId/voucherId），和 Stream 版消息体一致；
        //  消费者拿到后走 createVoucherOrder 写库
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setId(orderId);           // 订单 id（第 2 步生成的）
        voucherOrder.setUserId(userId);        // ⚠️ 必须带上：消费者线程没有请求上下文，只能从消息里取
        voucherOrder.setVoucherId(voucherId);
        try {
            // 同步发送：等 broker 落盘确认（SEND_OK）才返回，这里不追求吞吐，追求"消息发出去了"的确定性
            rocketMQTemplate.syncSend(SECKILL_ORDER_TOPIC, voucherOrder);
        } catch (Exception e) {
            // 发送失败 = 已知的失败窗口：Lua 已经预扣了 Redis 库存，但消息没出去 → 订单丢了。
            // 基础版①先这样兜底（返回失败+记日志），改造点③用事务消息把窗口彻底关上：
            // half 消息 → 本地事务(执行Lua) → commit/rollback → 超时回查
            log.error("MQ 发送失败，订单未入队！orderId={}", orderId, e);
            return Result.fail("系统繁忙，请稍后重试");
        }
        //6.立即返回订单 id，不等数据库写库（异步化的意义就在这）
        return Result.ok(orderId);
    }

    /**
     * 真正的写库逻辑（原样保留，一个字没改）。
     * 调用方变了：原来是内部类线程通过 AopContext 拿代理调，
     * 现在是 SeckillOrderListener 通过注入的接口代理调——两种方式都能让 @Transactional 生效。
     */
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        //⚠️ 本方法由 MQ 消费者线程调用：没有请求上下文，userId 不能用 UserHolder 取
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        //5.一人一单（数据库兜底校验，Redis 只是预判断）
        //5.1查询订单
        long count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        //5.2判断是否存在
        if (count > 0) {
            log.error("该用户已经购买过一次！");
            return;
        }
        //6.扣减库存（乐观锁，数据库才是最终真相）
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")//set stock = stock - 1
                .eq("voucher_id", voucherId).gt("stock", 0)//where voucher_id = ? and stock > 0
                .update();
        if (!success) {
            //扣减失败
            log.error("库存不足！");
            return;
        }
        //7.保存订单（订单对象在 seckillVoucher 里已建好，id 已生成，不再重复造）
        save(voucherOrder);
    }
}
```

---

## 五、新建 SeckillOrderListener.java（消费者）

**新建文件**：`src\main\java\com\hmdp\mq\SeckillOrderListener.java`（**新包 com.hmdp.mq**——在 java 目录右键 → New → Package 输入 `com.hmdp.mq`，再建类）。

```java
package com.hmdp.mq;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.Resource;                    // Boot3 是 jakarta，不是 javax（老坑）
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * 秒杀订单消费者 —— MQ 改造版，替换原 ch7 的 Stream 版 VoucherOrderHander 内部类。
 *
 * 比原版少了什么：
 *   自建消费组幂等创建 / XREADGROUP 双循环 / handlePendingList / XACK —— broker 全托管；
 *   消费失败抛异常即可，broker 按延迟梯度自动重投（默认 16 次），耗尽进死信队列。
 *
 * 幂等三层防线（改造点④）：
 *   ① setnx 按 orderId 短路重复消息（处理失败会退坑重抛）
 *   ② Redisson 锁串行同一用户的并发下单
 *   ③ createVoucherOrder 里 DB count 一人一单兜底
 */
@Component // 交给 Spring 管理，rocketmq-spring 扫描到 @RocketMQMessageListener 才会装配容器
@Slf4j
public class SeckillOrderListener implements RocketMQListener<VoucherOrder> {

    /** 消费幂等 key 前缀：mq:consumed:order:{orderId}，24h 过期（消息重投窗口远小于 24h） */
    private static final String CONSUMED_KEY_PREFIX = "mq:consumed:order:";

    @Resource
    private IVoucherOrderService voucherOrderService; // 注入的是接口代理：调 createVoucherOrder 事务生效
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 消息处理入口。两个返回语义（必须刻在脑子里）：
     *   正常 return  → broker 记 ACK，这条消息翻篇
     *   抛出异常     → 返回 RECONSUME_LATER，broker 按延迟梯度稍后重投（最多默认 16 次）
     */
    @Override
    public void onMessage(VoucherOrder voucherOrder) {
        //0.防御：消息体必须带 id 和 userId，缺了没法写库，抛出去让它进死信人工看
        Long orderId = voucherOrder.getId();
        if (orderId == null || voucherOrder.getUserId() == null) {
            throw new IllegalArgumentException("消息体字段缺失：" + voucherOrder);
        }
        String consumedKey = CONSUMED_KEY_PREFIX + orderId;
        //1.消费幂等（④）：setnx 按 orderId 占坑
        //  占不到 = 这条消息之前已经处理过（重投/Rebalance 导致的重复），直接跳过
        Boolean firstTime = stringRedisTemplate.opsForValue()
                .setIfAbsent(consumedKey, "1", Duration.ofHours(24)); // setnx + 过期时间原子执行
        if (Boolean.FALSE.equals(firstTime)) {
            log.warn("重复消息，已消费过，跳过：orderId={}", orderId);
            return; // 重复消息不是错误，正常 return = ACK，不抛异常不重试
        }
        try {
            //2.一人一单锁（Redisson，集群安全）——和 Stream 版同款逻辑，只是换了住处
            //  ⚠️ 异步线程没有请求上下文，userId 必须从订单对象里取（不能用 UserHolder）
            RLock lock = redissonClient.getLock("lock:order:" + voucherOrder.getUserId());
            boolean isLock = lock.tryLock();
            if (!isLock) {
                // 同用户并发抢锁失败：不能吞掉（吞了 = 丢单），
                // 抛出去让 MQ 稍后重投，重投后要么抢到锁，要么 DB 层一人一单兜底
                throw new IllegalStateException("获取锁失败，等待 MQ 重投：orderId=" + orderId);
            }
            try {
                //3.写库。注意：通过注入的接口调用 = 走代理 = @Transactional 生效。
                //  Stream 版为了这事不得不搞 AopContext.currentProxy() 存成员变量，
                //  MQ 版监听器是独立 Bean，这个 hack 从结构上消失了
                voucherOrderService.createVoucherOrder(voucherOrder);
            } finally {
                lock.unlock(); // 锁必须在 finally 释放
            }
        } catch (Exception e) {
            //4.处理失败：先把幂等坑退掉再重抛！
            //  否则坑占着、单没写成，MQ 重投上来时 setnx 失败被当成"重复消息"跳过 → 彻底丢单。
            //  （和 AI 模块 D3 知识库灌库"setnx 失败退坑"是同一个教训：占坑失败必须回滚占位）
            stringRedisTemplate.delete(consumedKey);
            log.error("订单消费失败，退坑等待 MQ 重投：orderId={}", orderId, e);
            throw e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e);
        }
        //5.走到这说明写库成功，正常 return = ACK
        log.info("秒杀订单消费完成：orderId={}", orderId);
    }
}
```

> 小贴士：`@RocketMQMessageListener` 还有个参数 `consumeMode = ConsumeMode.ORDERLY`（顺序消费），咱们**不用**——秒杀单之间没有顺序要求，默认 CONCURRENTLY 并发消费吞吐更好。顺序消费是另一个话题（课程里也明确跳过）。

---

## 六、编译检查

五个文件改完，`Ctrl+F9`（Build Project）：
- **import 报错**：八成是 IDEA 自动导入选错了包（`ConsumeMode`/`RocketMQMessageListener` 都在 `org.apache.rocketmq.spring.annotation` 下）
- **rocketMQTemplate 注入爆红**：检查 yaml 里 `rocketmq.producer.group` 有没有写
- 编译零错再进第七节

---

## 七、E2E 验证（复位 → 起服务 → 秒杀 → 对账）

### 7.1 复位测试数据（老套路，少了一项 Stream）

```bash
# Redis（虚拟机，redis-cli 必须先 AUTH 123321）
ssh root@192.168.197.131 "redis-cli -a 123321 set seckill:stock:10 100"
ssh root@192.168.197.131 "redis-cli -a 123321 del seckill:order:10"
```

MySQL（DataGrip 执行）：
```sql
DELETE FROM tb_voucher_order WHERE voucher_id = 10;
UPDATE tb_seckill_voucher SET stock = 100 WHERE voucher_id = 10;
```

> `stream.orders` 现在没人读了，Redis 里留着无害，想清爽可以顺手 `del stream.orders`。

### 7.2 检查 8081 没被旧实例占着（这个坑踩过 3 次了！）

```bash
netstat -ano | findstr :8081
# 有输出 → 旧实例还活着，必须杀：taskkill //PID <那行最后的数字> //F
```

改完代码必须重启后端，否则请求全被旧代码接走，结果全错还不知道为什么。

### 7.3 起服务 + 登录 + 秒杀

1. IDEA 启动 HmDianPingApplication，等控制台出现 Tomcat started on port 8081
2. 登录拿 token（POST，Body 用 JSON）：
   - `POST http://localhost:8081/user/code?phone=13600000003`
   - 取码：`ssh root@192.168.197.131 "redis-cli -a 123321 get login:code:13600000003"`
   - `POST http://localhost:8081/user/login`，Body：`{"phone":"13600000003","code":"上一步的码"}`
   - 响应 data 里拿 token
3. 秒杀（POST，Header 加 `authorization: <token>`）：
   - `POST http://localhost:8081/voucher-order/seckill/10`
   - 期望响应：`{"success": true, "data": <一长串订单id>}` ← **记下这个订单 id**

### 7.4 对账清单（全勾 = 改造点①④完成）

- [ ] IDEA 控制台：`秒杀订单消费完成：orderId=<你的id>`
- [ ] MySQL：`SELECT * FROM tb_voucher_order WHERE voucher_id=10` 多了一行，id = 返回的订单 id
- [ ] MySQL：`tb_seckill_voucher` 的 stock = 99
- [ ] Redis：`keys mq:consumed:order:*` 有 `mq:consumed:order:<订单id>`
- [ ] 运维视角看消息（昨晚问的"怎么看到消息"的 ops 答案）：
  `ssh root@192.168.197.131 "/usr/local/rocketmq/bin/mqadmin topicStatus -n 127.0.0.1:9876 -t seckill_order"`
  → maxOffset = 1，消息确实躺在主题里
- [ ] 再点一次秒杀 → 返回"不能重复下单"（Lua 拦的，根本不产生消息）

---

## 八、小贴士与坑（按概率排序）

1. **8081 旧实例**：改完代码不杀旧进程 = 全部白测（踩过 3 次），见 7.2
2. **producer.group 没配**：启动不报错，但 `@Resource RocketMQTemplate` 注入时炸，今天刚踩过
3. **虚拟机没开机**：Redis/MQ 全挂，现象是"服务器异常"（老朋友了），`ssh root@192.168.197.131 "redis-cli -a 123321 ping"` 一步确诊
4. **GBK 控制台乱码**：Git Bash 里 grep 中文日志要 `iconv -f GBK -t UTF-8`；IDEA 控制台一般正常。中文测试一律走 IDEA HTTP Client 或 UTF-8 文件，别用 Git Bash curl 发中文
5. **JDK17 不需要 add-opens**：starter 2.3.6 带 5.x client，今天实测无此需求（那是原生 client 4.9.4 路线的事）
6. **报错先看控制台堆栈**：WebExceptionAdvice 会把 RuntimeException 吞成"服务器异常"，唯一真相在红色堆栈里

---

## 九、面试预演 3 问（完整回答，改造笔记里再润色）

**问 1：为什么把 Redis Stream 换成 RocketMQ？**

> 开场：原项目异步秒杀用的是 Redis Stream 做消息队列，Lua 判断资格后 XADD 入队，单线程消费者 XREADGROUP 消费写库。换 RocketMQ 主要三个原因。展开：第一，可靠性——Stream 的消息在 Redis 里，持久化依赖 RDB/AOF，且消费失败的消息卡在 PendingList，我要自己写重捞逻辑；RocketMQ 消息落盘在 broker，消费失败自动按延迟梯度重投 16 次，耗尽进死信队列，可靠性兜底从"我写代码"变成"组件保证"。第二，功能——订单超时取消需要延时消息、下单扣库存一致性需要事务消息，这两个 RocketMQ 开箱即用，Stream 做不到。第三，面试价值——RocketMQ 是 Java 岗高频考点，事务消息的 half 机制能结合我的秒杀场景讲。收尾：Redis Stream 没有被扔掉，它承担轻量任务队列场景依然合适，我的选型标准是"业务对可靠性/功能的要求决定用什么组件"。

**问 2：MQ 消息重复消费怎么办？**

> 开场：RocketMQ 是 at-least-once 语义，重复投递一定会发生（消费超时、Rebalance、重试都可能），所以幂等必须做在消费端。展开：我做了三层。第一层 Redis setnx 按 orderId 占坑，同一单的重复消息直接跳过 ACK；关键细节是**处理失败要退坑**——先占坑再处理，处理抛异常时把坑删掉再重抛，否则重投上来会被误判成重复消息，彻底丢单，这个坑我在 AI 模块知识库灌库时踩过一次，所以这次直接规避。第二层 Redisson 锁串行同一用户的并发下单，防止两个线程同时处理同一用户的两条消息。第三层数据库一人一单 count 兜底，就算前两层全失效，唯一性约束还是守得住。收尾：三层是"快捷短路 → 并发控制 → 最终真相"的纵深防御，越往下越可靠、越往上越省成本。

**问 3：Lua 预扣库存之后，发 MQ 失败了怎么办？**

> 开场：这是我改造时主动留下的已知问题。原 Stream 版把入队写在 Lua 里，判断和入队原子完成；换 RocketMQ 后 Lua 做不了发 MQ，拆成"Lua 判断 → 发消息"两步，中间就有了失败窗口——Lua 过了、Redis 库存扣了，但消息没发出去，用户被扣了资格却没订单。展开：基础版我的兜底是 catch 发送异常、返回用户"系统繁忙"并记错误日志，但这只是把问题显式化，没有解决。真正解法是 RocketMQ 的事务消息：先发 half 消息（消费者不可见），再执行本地事务（就是执行 Lua），成功 commit 消息才可见、失败 rollback 消息作废；如果执行完还没来得及 commit 应用就崩了，broker 超时回查，我根据 Lua 结果（比如 Redis 里的资格标记）决定 commit 还是 rollback。收尾：这正是我下一步改造点③要做的事，也是我选 RocketMQ 而不是 RabbitMQ 的核心原因——事务消息开箱即用。

---

## 十、小总结

| 维度 | Stream 版（改造前） | RocketMQ 版（改造后） |
|------|------|------|
| 入队 | Lua 内 XADD（原子） | Lua 判断 → Java syncSend（两步，窗口留给③关） |
| 消费者 | 内部类 + 单线程池自管 | 独立 Listener Bean，broker 托管 |
| 失败处理 | PendingList 打转 + 自写重捞 | 抛异常 → broker 重投 16 次 → 死信 |
| 幂等 | DB count + 锁 | setnx 退坑 + 锁 + DB count（三层） |
| 事务代理 | AopContext hack 存成员变量 | 注入接口天然代理，hack 删除 |
| 订单超时取消 | 没有 | 改造点②：延时消息（10m/20m 档取舍） |

**完成标准**：7.4 对账清单全勾 → 改造点①④收官 → 回来喊我看结果，然后开②延时消息。
