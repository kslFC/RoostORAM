#!/bin/sh
# src 配下の Java ソースをコンパイルする。
# 古い .class が残っていても依存解決で拾わないように、実験で使う全ソースを明示してビルドする。
# --release 17 に固定し、Java 21 などで作られた class version 65 の混入を避ける。
javac --release 17 -cp .:./lib/guava-33.0.0-jre.jar \
  com/ringoram/*.java \
  com/example/LSH.java \
  com/example/Word2VecSentenceToBin.java \
  com/server/Server.java \
  com/client/*.java
