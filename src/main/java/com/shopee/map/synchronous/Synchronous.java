package com.shopee.map.synchronous;

import com.shopee.map.schema.TraceMsg;
import com.shopee.map.schema.SynIndexSchema;
import com.shopee.map.schema.SynPpSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class Synchronous {
    // 初始化配置
    public final static Logger LOGGER = LoggerFactory.getLogger(Synchronous.class);
    // 主函数，启动Synchronous模块
    public static void main(String[] args) throws Exception {
        // 从命令行中获取环境信息
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        String istestEnvParamter = properties.getProperty("isTestEnv");
        boolean isTestEnv = istestEnvParamter.equals("true");
        // 初始化TraceMsg
        TraceMsg.InitTrace(isTestEnv);
        SynchronousConfig synchronousConfig = SynchronousConfig.init(isTestEnv);
        // 使用System.out.println会在每一个Task（即每个TaskManager的实例）中打印，而不是只在JobManager或者全局仅打印一次。
        // 因为Flink的main方法会在JobGraph生成和各算子链任务启动时分别被运行。
        // LOGGER.info 和 System.out.println 相比，性能通常更高，原因有二：
        // 1. 它有异步打印、缓冲和批量写出等机制，减少阻塞和 IO 次数；
        // 2. 可以灵活配置日志级别和输出位置，生产环境推荐用日志框架而不是 System.out。
        // 另外 LOGGER.info 只在作业 client 端 main 函数执行一次，并没有像 System.out.println 那样每个 Task 实例都执行，避免了无意义的重复输出和性能浪费。
        LOGGER.info("synchronousConfig(JSON):{}", GsonUtil.BeanToJson(synchronousConfig));
        LOGGER.info("synchronousConfig(toString):{}", synchronousConfig);

        // 下面这三行代码用于创建Flink的流式执行环境和Table环境。
        // 这种流程和Spark的Session/Context初始化很类似：
        // Spark通过SparkSession.builder()创建SparkSession用于执行作业和表相关操作；
        // Flink通过StreamExecutionEnvironment.getExecutionEnvironment()创建env，并通过EnvironmentSettings/StreamTableEnvironment.create来支持表操作。
        // 两者都是提交作业的统一入口、配置环境变量、进行核心API调用的基础，十分相似。

        // 创建Flink流式执行环境（等价于Spark的SparkContext或SparkSession环境初始化）
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 创建流处理表的环境配置（类似Spark SQL中的Session/Context配置）
        EnvironmentSettings tabSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment.create(env, tabSettings);

        env.getConfig().setGlobalJobParameters(synchronousConfig);

        // 设置Checkpoint机制:
        // 1. EXACTLY_ONCE 确保端到端语义，每条消息仅处理一次
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // 2. Checkpoint间隔：10分钟
        env.getCheckpointConfig().setCheckpointInterval(10 * 60 * 1000L);

        // 3. Checkpoint超时时间：10分钟
        env.getCheckpointConfig().setCheckpointTimeout(10 * 60 * 1000L);

        // 这里类似于 Spark 的 repartition，设置了全局并行度为 40，决定了后续算子的 task 分区数
        env.setParallelism(40);

        // 配置Kafka源
        // 消费组(Consumer Group)是在代码中指定名称即可创建，Kafka会自动在服务端注册并管理该消费组的位移（offset）等信息。
        // 也就是说，只需在此处代码传入消费组名（如needUpdateToEsCg），不需要提前在Kafka端手动配置消费组。
        // 如果指定的消费组在Kafka端已经存在，则新Consumer会加入该消费组；如果不存在，Kafka会自动创建并追踪它。
        // Kafka 相关配置在 SynchronousConfig 中统一管理，当前模块只需要从中构建 Source

        // 同步模块只对需要更新的数据进行同步
        // 三个入参，数据源、水位线策略、算子名称
        DataStreamSource<String> needUpdateDataStreamSource =
                env.fromSource(SynchronousUtil.getKfkSource(synchronousConfig),
                        WatermarkStrategy.noWatermarks(),
                        "data-need-update");

        // 开始处理需要更新的数据
        // 处理流程
        // 针对每条分发数据，查找查询平台ES索引，获取旧索引数据的routing
        // 针对每条分发数据，查询Hbase，找到所有与之关联的Pp数据
        // 针对获取到的Pp，查找查询平台PpES索引，获取旧索引数据的routing
        // 输出两个侧输出流，一个侧输出流用于存储index数据，一个侧输出流用于存储Pp数据
        // 根据routing删除旧数据，重新index数据
        // 使用 ProcessFunction 支持侧输出流，内部进行 Distribution → SynIndex/SynPp 的转换
        // 为何使用Object作为输出类型？
        // 因为需要输出两个侧输出流，一个是SynIndexSchema，一个是SynPpSchema，所以需要使用Object作为输出类型
        // 兼容两种不同的输出类型
        // Flink 不支持泛型（例如 ? extends SynchronousSchema）作为 DataStream 类型，因为泛型被类型擦除、类型推断也无法约束 Object。 
        // 目前只能用 Object，但后续实际流转内容只包含 SynIndexSchema/SynPpSchema，并可在运行时报错定位不符类型。
        // 如果需要类型更严格，可在 RichProcessFlatMap 内对输出做 instanceof 检查/约束。
        SingleOutputStreamOperator<Object> processStream = needUpdateDataStreamSource
                .process(new SynchronousRichProcessFlatMap(synchronousConfig, isTestEnv))
                .name("process-distribution-to-SynchronousSchema");

        // 步骤2：提取index侧输出流
        DataStream<SynIndexSchema> indexStream = processStream
                .getSideOutput(SynchronousConst.getIndexOutputTag())
                .map(x -> x)
                .name("extract-index-stream");
        
        // 步骤3：提取pp侧输出流
        DataStream<SynPpSchema> ppStream = processStream
                .getSideOutput(SynchronousConst.getPpOutputTag())
                .map(x -> x)
                .name("extract-pp-stream");

        // 将 index 侧输出流写入 ES
        indexStream
                .addSink(SynchronousUtil.getEsSink(synchronousConfig))
                .name("es-index-sink");

        // 将 pp 侧输出流写入 ES
        ppStream
                .addSink(SynchronousUtil.getEsSink(synchronousConfig))
                .name("es-pp-sink");

        env.execute("Synchronous");
    }
}
