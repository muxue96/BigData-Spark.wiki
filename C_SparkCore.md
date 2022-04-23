# SparkCore-RDD概述

---

## Spark三大数据结构

RDD : 弹性分布式数据集
累加器：分布式共享只写变量
广播变量：分布式共享只读变量

## RDD（Resilient Distributed Dataset）

弹性分布式数据集，是 Spark 中最基本的数据 处理模型。代码中是一个抽象类，它代表一个弹性的、不可变、可分区、里面的元素可并行 计算的集合
弹性：
存储的弹性：内存与磁盘的自动切换
容错的弹性：数据丢失可以自动恢复
计算的弹性：计算出错重试机制
分片的弹性：可根据需要重新分片
分布式：数据存储在大数据集群不同节点上
数据集：RDD 封装了计算逻辑，并不保存数据
数据抽象：RDD 是一个抽象类，需要子类具体实现
不可变：RDD 封装了计算逻辑，是不可以改变的，想要改变，只能产生新的 RDD，在新的 RDD 里面封装计算逻辑
可分区、并行计算

## 核心属性

分区列表
RDD 数据结构中存在分区列表，用于执行任务时并行计算，是实现分布式计算的重要属性
分区计算函数
Spark 在计算时，是使用分区函数对每一个分区进行计算
分区计算函数
Spark 在计算时，是使用分区函数对每一个分区进行计算
分区器（可选）
当数据为 KV 类型数据时，可以通过设定分区器自定义数据的分区
首选位置（可选）
计算数据时，可以根据计算节点的状态选择不同的节点位置进行计算
,判断计算发送到哪个节点效率最优（移动数据不如移动计算）,节约网络io

## 执行原理

Spark 框架在执行时，先申请资源，然后将应用程序的数据处理逻辑分解成一个一个的计算任务。然后将任务发到已经分配资源的计算节点上, 按照指定的计算模型进行数据计算，最后得到计算结果

1.启动 Yarn 集群环境

![0fc3e837b4996c30757ebb2d12ee119f](https://user-images.githubusercontent.com/90905777/164878120-f1f63e16-14a1-4b20-9f19-a3f86c00ad9a.png)

2.Spark 通过申请资源创建调度节点和计算节点

![558edece5f0c40c4332b591177d09acb](https://user-images.githubusercontent.com/90905777/164878133-171667a9-3804-4cd9-ace4-87591f62301c.png)

3.Spark 框架根据需求将计算逻辑根据分区划分成不同的任务

![602446513521e63a044fcba645009acc](https://user-images.githubusercontent.com/90905777/164878159-ccb70fe1-f334-4396-b559-087215bdd35e.png)

4.调度节点将任务根据计算节点状态发送到对应的计算节点进行计算

![60aa51f25cd2f3d2de556e7436bb6c5c](https://user-images.githubusercontent.com/90905777/164878167-a8d77a00-e60f-4e9c-8a16-5a29aa2ba667.png)

从以上流程可以看出 RDD 在整个流程中主要用于将逻辑进行封装，并生成 Task 发送给Executor 节点执行计算，接下来我们就一起看看 Spark 框架中 RDD 是具体是如何进行数据处理的
# SparkCore-RDD基础编程

---

## RDD创建

1.从集合（内存）中创建 RDD

```scala
val array = Array(1,2,3,4,5)
val rdd1 = sc.parallzlize(array)
val rdd2 = sc.makeRDD(array)
```

2.从外部存储（文件）创建 RDD

```scala
sc.textFile
```

## 读取文件

读取本地文件系统生成RDD

```scala
sc.textFile("file:///文件路径")（以行为单位读取数据）
sc.wholeTextFiles("file:///文件路径")（以文件为单位读取数据）
```

读取hdfs文件系统生成RDD

```scala
sc.textFile("hdfs://主机名:9000/文件路径")
sc.textFile("文件夹路径")
sc.wholeTextFiles("hdfs://主机名:9000/文件路径")
sc.wholeTextFiles("文件夹路径")
```
[RDD_create01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_create01.scala)

[RDD_create02.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_create02.scala)

[RDD_create03.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_create03.scala)

## RDD分区

分区原则

尽量将分区个数等于集群中CPU核心的数量

分区作用

1.增加程序的并行度实现分布式的计算

2.分区可以减少通信开销，提高程序性能

默认分区数量(Localspark.default.paralletlism)

local模式:默认为本地机器的CPU数目，若设置了local[N],则默认为N

Mesos模式:分区默认为8

Standlone或Yarn:集群中CPU数目的总和与2比较，哪个值较大就作为默认值

手动设置分区

在调用textFile和parallelize或者makeRDD方法时手动指定分区个数(如果从hdfs中读取，则分区数默认为文件分片数（128MB/片）)

```scala
sc.textFile(path,partionnum)
sc.parallelize(array,partionnum)
sc.makeRDD(array,partionnum)
```

案例：

[RDD_partition01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_partition01.scala)

[RDD_partition02.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_partition02.scala)

转换操作得到新的RDD时直接调用repartion(partionNum)即可强制指定分区数量

```scala
rdd.repartition(partionnum)
```

查看分区数量

```scala
rdd.partitions.size
```

注意：

1.rdd的计算一个分区内 的数据是一个一个执行逻辑的，只有前面一个数据全部的逻辑执行完毕后，下一个数据才会执行逻辑，分区内的数据的执行是有序的

2.不同分区数据计算是无序的案例：

案例：

[RDD_partition.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_partition.scala)
# SparkCore-RDD算子

---

## RDD算子

转换算子：功能的补充和封装，将旧的RDD包装成新的RDD

行动算子：触发任务的调度和作业的执行

## RDD转换算子

RDD 根据数据处理方式的不同将算子整体上分为 Value 类型、双 Value 类型和Key-Value

Value 类型

map：将每个元素传递到函数func中并将结果返回为一个新的数据集

案例：

[RDD_transformation_map.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_map.scala)

练习：从服务器日志数据 apache.log 中获取用户请求 URL 资源路径

数据：

[agent.log](https://github.com/muxue96/BigData-Spark/blob/8378eb16fd302b3fadc2d36dea5cae3236c2bac3/%E6%95%B0%E6%8D%AE/agent.log)

源码 ：

[RDD_transformation_map01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_map01.scala)

mapPartitions：将待处理的数据以分区为单位发送到计算节点进行处理，这里的处理是指可以进行任意的处理，哪怕是过滤数据，在处理时同时可以获取当前分区索引

案例：

[RDD_transformation_mapPartitions.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_mapPartitions.scala)

练习：获取每个数据分区的最大值

源码：

[RDD_transformation_mapPartitions01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_mapPartitions01.scala)

mapPartitionsWithIndex：将待处理的数据以分区为单位发送到计算节点进行处理，这里的处理是指可以进行任意的处理，哪怕是过滤数据，在处理时同时可以获取当前分区索引

案例：

[RDD_transformation_mapPartitionsWithIndex.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_mapPartitionsWithIndex.scala)

练习：获取第二个数据分区的数据

源码：

[RDD_transformation_mapPartitionsWithIndex01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_mapPartitionsWithIndex01.scala)

flatMap：与map相似，但每个输入元素都可以映射到0或多个输出结果

案例：

[RDD_transformation_flatMap.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_flatMap.scala)

[RDD_transformation_flatMap01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_flatMap01.scala)

练习：将 List(List(1,2),3,List(4,5))进行扁平化操作

源码：

[RDD_transformation_flatMap02.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_flatMap02.scala)

glom：将同一个分区的数据直接转换为相同类型的内存数组进行处理，分区不变

案例：

[RDD_transformation_glom.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_glom.scala)

练习：计算所有分区最大值求和（分区内取最大值，分区间最大值求和）

源码：

[RDD_transformation_glom01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_glom01.scala)

groupBy：将数据根据指定的规则进行分组, 分区默认不变，但是数据会被打乱重新组合，我们将这样的操作称之为 shuffle。极限情况下，数据可能被分在同一个分区中（一个组的数据在一个分区中，但是并不是说一个分区中只有一个组）

案例：

[RDD_transformation_groupBy.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_groupBy.scala)

练习：将 List("Hello", "hive", "hbase", "Hadoop")根据单词首写字母进行分组

源码：

[RDD_transformation_groupBy01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_groupBy01.scala)

练习：从服务器日志数据 apache.log 中获取每个时间段访问量

源码：

[RDD_transformation_groupBy02.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_groupBy02.scala)

filter：将数据根据指定的规则进行筛选过滤，符合规则的数据保留，不符合规则的数据丢弃。当数据进行筛选过滤后，分区不变，但是分区内的数据可能不均衡，生产环境下，可能会出现数据倾斜

案例：

[RDD_transformation_filter.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_filter.scala)

练习：从服务器日志数据 apache.log 中获取 2015 年 5 月 17 日的请求路径

源码：

[RDD_transformation_filter01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_filter01.scala)

sample：根据指定的规则从数据集中抽取数据

```scala
val dataRDD = sparkContext.makeRDD(List(
 1,2,3,4
),1)
// 抽取数据不放回（伯努利算法）
// 伯努利算法：又叫 0、1 分布。例如扔硬币，要么正面，要么反面。
// 具体实现：根据种子和随机算法算出一个数和第二个参数设置几率比较，小于第二个参数要，大于不
要
// 第一个参数：抽取的数据是否放回，false：不放回
// 第二个参数：抽取的几率，范围在[0,1]之间,0：全不取；1：全取；
// 第三个参数：随机数种子
val dataRDD1 = dataRDD.sample(false, 0.5)
// 抽取数据放回（泊松算法）
// 第一个参数：抽取的数据是否放回，true：放回；false：不放回
// 第二个参数：重复数据的几率，范围大于等于 0.表示每一个元素被期望抽取到的次数
// 第三个参数：随机数种子
val dataRDD2 = dataRDD.sample(true, 2)
```

distinct：将数据集中重复的数据去重

案例：

[RDD_transformation_distinct.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_distinct.scala)

coalesce：根据数据量缩减分区，用于大数据集过滤后，提高小数据集的执行效率。当 spark 程序中，存在过多的小任务的时候，可以通过 coalesce 方法，收缩合并分区，减少分区的个数，减小任务调度成本

案例1：

[RDD_transformation_coalesce.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_coalesce.scala)

案例2：

[RDD_transformation_coalesce01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_coalesce01.scala)

repartition：该操作内部其实执行的是 coalesce 操作，参数 shuffle 的默认值为 true。无论是将分区数多的，RDD 转换为分区数少的 RDD，还是将分区数少的 RDD 转换为分区数多的 RDD，repartition操作都可以完成，因为无论如何都会经 shuffle 过程

```scala
val dataRDD = sparkContext.makeRDD(List(1,2,3,4,1,2),2)
val dataRDD1 = dataRDD.repartition(4)
```

sortBy：该操作用于排序数据。在排序之前，可以将数据通过 f 函数进行处理，之后按照 f 函数处理的结果进行排序，默认为升序排列。排序后新产生的 RDD 的分区数与原 RDD 的分区数一致。中间存在 shuffle 的过程

```scala
//先按照长度降序排，长度相等时使用字母表的升序排
val dataRDD  = List("hello","world","atguigu","aaa","bbb")
val dataRDD1 = dataRDD.sortBy(x =>(x.length,x))(Ordering.Tuple2(Ordering.Int.reverse,Ordering.String))
#注意:在使用sortBy时，如果用第二个括号也要加参数的时候，前面的数据不能是RDD类型
			如果前面是RDD类型，那我们就用collect采集结果成array类型
```

案例1：

[RDD_transformation_sortBy.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_sortBy.scala)

案例2：

[RDD_transformation_sortBy01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_sortBy01.scala)

双 Value 类型

intersection：对源 RDD 和参数 RDD 求交集后返回一个新的 RDD

```scala
val dataRDD1 = sparkContext.makeRDD(List(1,2,3,4))
val dataRDD2 = sparkContext.makeRDD(List(3,4,5,6))
val dataRDD = dataRDD1.intersection(dataRDD2)
```

union：对源 RDD 和参数 RDD 求并集后返回一个新的 RDD

```scala
val dataRDD1 = sparkContext.makeRDD(List(1,2,3,4))
val dataRDD2 = sparkContext.makeRDD(List(3,4,5,6))
val dataRDD = dataRDD1.union(dataRDD2)
```

subtract：以一个 RDD 元素为主，去除两个 RDD 中重复元素，将其他元素保留下来。求差集

```scala
val dataRDD1 = sparkContext.makeRDD(List(1,2,3,4))
val dataRDD2 = sparkContext.makeRDD(List(3,4,5,6))
val dataRDD = dataRDD1.subtract(dataRDD2)
```

zip：将两个 RDD 中的元素，以键值对的形式进行合并。其中，键值对中的 Key 为第 1 个 RDD中的元素，Value 为第 2 个 RDD 中的相同位置的元素

```scala
val dataRDD1 = sparkContext.makeRDD(List(1,2,3,4))
val dataRDD2 = sparkContext.makeRDD(List(3,4,5,6))
val dataRDD = dataRDD1.zip(dataRDD2)
```

上面四个算子的案例源码：

[RDD_transformation_twoValue.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_twoValue.scala)

partitionBy：将数据按照指定 Partitioner 重新进行分区。Spark 默认的分区器HashPartitioner

案例：

[RDD_transformation_partitionBy.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_partitionBy.scala)

reduceByKey：可以将数据按照相同的 Key 对 Value 进行聚合

案例：

[RDD_transformation_reduceByKey.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_reduceByKey.scala)

groupByKey：将数据源的数据根据 key 对 value 进行分组

案例：

[RDD_transformation_groupBykey.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_groupBykey.scala)

```jsx
reduceByKey 和 groupByKey 的区别：
从 shuffle 的角度：reduceByKey 和 groupByKey 都存在 shuffle 的操作，但是 reduceByKey
可以在 shuffle 前对分区内相同 key 的数据进行预聚合（combine）功能，这样会减少落盘的
数据量，而 groupByKey 只是进行分组，不存在数据量减少的问题，reduceByKey 性能比较高。

从功能的角度：reduceByKey 其实包含分组和聚合的功能。GroupByKey 只能分组，不能聚合，
所以在分组聚合的场合下，推荐使用 reduceByKey，如果仅仅是分组而不需要聚合。那么还是只能使用 groupByKey
```

aggregateByKey：将数据源的数据根据 key 对 value 进行分组

案例：

[RDD_transformation_aggregateByKey.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_aggregateByKey.scala)

[RDD_transformation_aggregateByKey01.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_aggregateByKey01.scala)

foldByKey：当分区内计算规则和分区间计算规则相同时，aggregateByKey 就可以简化为 foldByKey

案例：

[RDD_transformation_foldByKey.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_foldByKey.scala)

combineByKey：最通用的对 key-value 型 rdd 进行聚集操作的聚集函数（aggregation function），类似于aggregate()，combineByKey()允许用户返回值的类型与输入不一致

案例：

[RDD_transformation_combineByKey.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_combineByKey.scala)

join：在类型为(K,V)和(K,W)的 RDD 上调用，返回一个相同 key 对应的所有元素连接在一起的(K,(V,W))的 RDD

案例：

[RDD_transformation_join.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_join.scala)

leftOuterJoin：类似于 SQL 语句的左外连接

案例：

[RDD_transformation_leftOuterJoin.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_leftOuterJoin.scala)

cogroup：在类型为(K,V)和(K,W)的 RDD 上调用，返回一个(K,(Iterable<V>,Iterable<W>))类型的RDD

案例：

[RDD_transformation_cogroup.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_cogroup.scala)

---

## RDD行动算子

所谓的行动算子，其实就是触发作业(Job)执行的方法，底层代码调用的是环境对象的runJob方法

reduce：聚集 RDD 中的所有元素，先聚合分区内数据，再聚合分区间数据

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
val reduceResult = rdd.reduce(_+_)//返回的是值，不是rdd
```

collect：在驱动程序中，以数组 Array 的形式返回数据集的所有元素

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
rdd.collect// 收集数据到 Driver,返回的是数组
```

count：返回 RDD 中元素的个数

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
val countResult = rdd.count()
```

first：返回 RDD 中的第一个元素

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
val firstResult = rdd.first()
```

take：返回一个由 RDD 的前 n 个元素组成的数组

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
val takeResult = rdd.take(2)
```

takeOrdered：返回该 RDD 排序后的前 n 个元素组成的数组

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
val result = rdd.takeOrdered(2)
```

aggregate：分区的数据通过初始值和分区内的数据进行聚合，然后再和初始值进行分区间的数据聚合

```scala
val rdd = sc.makeRDD(List(1, 2, 3, 4), 8)
val result = rdd.aggregate(0)(_ + _, _ + _)
val result1 = rdd.aggregate(10)(_ + _, _ + _)
```

fold：折叠操作，aggregate 的简化版操作

```scala
val rdd = sc.makeRDD(List(1, 2, 3, 4))
val foldResult = rdd.fold(0)(_+_)
```

countByKey：统计每种 key 的个数

```scala
val rdd = sc.makeRDD(List(("a", 1), ("a", 1), ("a", 1), ("b", 2), ("c", 3), ("c", 3)))
val result = rdd.countByKey()
```

countByValue：统计每种元素的个数

```scala
val rdd = sc.makeRDD(List(1，2，3，4，4))
val result = rdd.countByValue()
```

save相关算子：统计每种元素的个数

```scala
// 保存成 Text 文件
rdd.saveAsTextFile("output")
// 序列化成对象保存到文件
rdd.saveAsObjectFile("output1")
// 保存成 Sequencefile 文件
rdd.map((_,1)).saveAsSequenceFile("output2")//数据的格式必须为k-v类型
```

foreach：分布式遍历 RDD 中的每一个元素，调用指定函数

```scala
val rdd = sc.makeRDD(List(1,2,3,4))
// 收集后打印，其实是Driver端内存集合的循环遍历方法
rdd.map(num => num).collect().foreach(println)
// 分布式打印，在excuter端打印,其实是Executor端内存数据打印
rdd.foreach(println)
区别：
收集后打印，打印出的数据是是有顺序的；分布式打印，打印出的数据是无序的；
因为采集会根据分区的顺序采集回来再打印

```

小结：

```bash
算子：Operator(操作)
RDD的方法和Scala集合对象的方法不一样
集合对象的方法都是在同一个节点的内存中完成的。
RDD的方法可以将计算逻辑发送到Executor端（分布式节点）执行
为了区分不同的处理效果，所以将RDD的方法称之为算子。
RDD的方法外部的操作都是在Driver端执行的，而方法内部的逻辑代码是在Executor端执行的
```

[Spark07_RDD_Operator_Action.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/Spark07_RDD_Operator_Action.scala)
# RDD序列化

1）闭包检查

```bash
从计算的角度, 算子以外的代码都是在 Driver 端执行, 算子里面的代码都是在 Executor
端执行。那么在 scala 的函数式编程中，就会导致算子内经常会用到算子外的数据，这样就
形成了闭包的效果，如果使用的算子外的数据无法序列化，就意味着无法传值给 Executor
端执行，就会发生错误，所以需要在执行任务计算前，检测闭包内的对象是否可以进行序列
化，这个操作我们称之为闭包检测。(Scala2.12 版本后闭包编译方式发生了改变)
```

2）序列化方法和属性

```bash
从计算的角度, 算子以外的代码都是在 Driver 端执行, 算子里面的代码都是在 Executor端执行
```

[RDD_transformation_serial.scala](https://github.com/muxue96/BigData-Spark/blob/a97c05395bab284986474e4b0205758b3d698f59/%E4%BB%A3%E7%A0%81/RDD_transformation_serial.scala)

3）Kryo 序列化框架

```bash
Java 的序列化能够序列化任何的类。但是比较重（字节多），序列化后，对象的提交也
比较大。Spark 出于性能的考虑，Spark2.0 开始支持另外一种 Kryo 序列化机制。Kryo 速度
是 Serializable 的 10 倍。当 RDD 在 Shuffle 数据的时候，简单数据类型、数组和字符串类型
已经在 Spark 内部使用 Kryo 来序列化。
注意：即使使用 Kryo 序列化，也要继承 Serializable 接口。
```
# RDD的依赖关系

1）RDD 血缘关系

```bash
RDD 只支持粗粒度转换，即在大量记录上执行的单个操作。将创建 RDD 的一系列 Lineage
（血统）记录下来，以便恢复丢失的分区。RDD 的 Lineage 会记录 RDD 的元数据信息和转
换行为，当该 RDD 的部分分区数据丢失时，它可以根据这些信息来重新运算和恢复丢失的数据分区。
RDD.toDebugString（打印RDD的血缘关系）
```

2）RDD 依赖关系

```bash
依赖关系其实就是两个相邻 RDD 之间的关系
RDD.dependencies（打印RDD的依赖关系）
```

3）RDD 窄依赖

```bash
窄依赖表示每一个父(上游)RDD 的 Partition 最多被子（下游）RDD 的一个 Partition 使用，
窄依赖我们形象的比喻为独生子女。简单来说，一对一 或 多对一。
```

4）宽依赖

```bash
宽依赖表示同一个父（上游）RDD 的 Partition 被多个子（下游）RDD 的 Partition 依赖，会
引起 Shuffle，总结：宽依赖我们形象的比喻为多生。简单来说，一对多 或 多对多。
```

5）RDD 阶段划分

```bash
DAG（Directed Acyclic Graph）有向无环图是由点和线组成的拓扑图形，该图形具有方向，不会闭环。
例如，DAG 记录了 RDD 的转换过程和任务的阶段。
```

![Untitled](https://user-images.githubusercontent.com/90905777/164878210-0dd9c28c-e5e3-4df9-84f2-2b0d248b1abe.png)

6）RDD 任务划分

```bash
RDD 任务切分中间分为：Application、Job、Stage 和 Task

Application：初始化一个 SparkContext 即生成一个 Application；
Job：一个 Action 算子就会生成一个 Job；
Stage：Stage 等于宽依赖(ShuffleDependency)的个数加 1；
Task：一个 Stage 阶段中，最后一个 RDD 的分区个数就是 Task 的个数。

注意：Application->Job->Stage->Task 每一层都是 1 对 n 的关系。
```