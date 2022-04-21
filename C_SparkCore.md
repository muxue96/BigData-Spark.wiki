1.# SparkCore-RDD概述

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

![0fc3e837b4996c30757ebb2d12ee119f.png](0fc3e837b4996c30757ebb2d12ee119f.png)

2.Spark 通过申请资源创建调度节点和计算节点

![558edece5f0c40c4332b591177d09acb.png](558edece5f0c40c4332b591177d09acb.png)

3.Spark 框架根据需求将计算逻辑根据分区划分成不同的任务

![602446513521e63a044fcba645009acc.png](602446513521e63a044fcba645009acc.png)

4.调度节点将任务根据计算节点状态发送到对应的计算节点进行计算

![60aa51f25cd2f3d2de556e7436bb6c5c.png](60aa51f25cd2f3d2de556e7436bb6c5c.png)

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

案例：

[RDD_create01.scala](RDD_create01.scala)

[RDD_create02.scala](RDD_create02.scala)

[RDD_create03.scala](RDD_create03.scala)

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

[RDD_partition01.scala](RDD_partition01.scala)

[RDD_partition02.scala](RDD_partition02.scala)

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

[RDD_partition.scala](RDD_partition.scala)