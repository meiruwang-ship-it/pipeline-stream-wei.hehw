## note


1. 以flink任务的形式为各个模块准备测试数据，下发到对应的kafka topic中
2. 原则上只能在test env中运行
3. 对于每个模块（access, standard, aggregate, control... ），可以针对性的开发相关的flink逻辑