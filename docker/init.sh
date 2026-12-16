#!/bin/bash
set -e

echo "Attente du NameNode HDFS..."
until curl -sf http://namenode:9870/webhdfs/v1/?op=LISTSTATUS > /dev/null; do
  sleep 2
done
echo "HDFS disponible."

python3 -c '
from hdfs import InsecureClient
client = InsecureClient("http://namenode:9870", user="root")
client.makedirs("/bronze/rte")
client.makedirs("/gold/rte")
print("Repertoires /bronze/rte et /gold/rte prets dans HDFS")
'
