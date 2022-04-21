## Spark的启动

```bash
start-all.sh #先启动hadoop
cd /export/servers/spark/sbin #切换到sbin目录下
./start-all.sh #启动spark集群
```

## Spark命令行

```bash
spark-shell
```

## Spark提交应用程序

| 参数 | 解释 | 可选值举例 |
| --- | --- | --- |
| --class | Spark程序中包含主函数的类 |  |
| --master | Spark程序运行的模式(环境) | 模式：local[*]、spark://主机名:7077 |
| --executor 1G | 指定每个可用内存为1G | 符合集群内存配置即可 |
| --total-executor-cores 2 | 指定所有executor使用的cpu核数为两个 | 同上 |
| --executor-cores | 指定每个executor使用的cpu核数为两个 | 同上 |
| application-jar | 打包好的应用jar，包含依赖。这个URL在集群中全局可见。 | 同上 |

### Local模式提交

```jsx
bin/spark-submit \
--class org.apache.spark.examples.SparkPi \
--master local[2] \
./examples/jars/spark-examples_2.11-2.0.0.jar \
10
#org.apache.spark.examples.SparkPi表示要执行程序的主类
#local[2] 运行模式
#spark-examples_2.12-3.0.0.jar 运行类所在的 jar 包
#数字 10 表示程序的入口参数，用于设定当前应用的任务数量
```

### Standalone模式提交

```jsx
bin/spark-submit \
--class org.apache.spark.examples.SparkPi \
--master spark://master:7077 \
./examples/jars/spark-examples_2.11-2.0.0.jar \
10
```

### Yarn模式提交

```jsx
bin/spark-submit \
--class org.apache.spark.examples.SparkPi \
--master yarn \
./examples/jars/spark-examples_2.11-2.0.0.jar \
10
```