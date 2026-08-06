#!/bin/sh
# src で生成された .class を実行用の bin ディレクトリへ反映する。
# run_client.sh/run_server.sh は bin 側のクラスを使うため、ソース修正後はこのコピーが必要。
mv ./com/server/*.class ../bin/com/server/
mv ./com/ringoram/*.class ../bin/com/ringoram/
mv ./com/client/*.class ../bin/com/client/
mv ./com/example/*.class ../bin/com/example/
