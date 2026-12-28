FROM flink:2.2.2-java21
# HDFS access for checkpoints and FileSink
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/commons-logging/commons-logging/1.3.4/commons-logging-1.3.4.jar /opt/flink/lib/
USER root
RUN chmod 644 /opt/flink/lib/hadoop-client-*.jar /opt/flink/lib/commons-logging-*.jar
USER flink
