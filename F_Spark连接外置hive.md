```html
步骤一:
把spark的metastore_db文件#metastore_db->元数据库
注意：另外两台机器也要删除
步骤二:
修改hive的conf目录下的hive-site.xml文件
cd /export/servers/hive/conf
vi hive-site.xml
(找到name相同的地方把value改)
<property>
	<name>hive.server2.enable.doAs</name>
	<value>false</value>
</property>
<property>
	<name>hive.metastore.schema.verification</name>
	<value>false</value>
</property>
步骤三：
改完后把文件拷贝到spark的conf目录下(也要把mysql的驱动包放到spark的jars目录下)
cp /export/servers/hive/conf/hive-site.xml /export/servers/spark/conf
cp /export/servers/hive/lib/mysql-connector-java-5.1.46.jar /export/servers/spark/jars
注意：另外两台机器也要分发
分发hive-site.xml
scp -r /export/servers/hive/conf/hive-site.xml root@slave1:/export/servers/spark/conf
scp -r /export/servers/hive/conf/hive-site.xml root@slave2:/export/servers/spark/conf
分发mysql驱动包
scp -r /export/servers/hive/lib/mysql-connector-java-5.1.46.jar root@slave1:/export/servers/spark/jars
scp -r /export/servers/hive/lib/mysql-connector-java-5.1.46.jar root@slave2:/export/servers/spark/jars

```