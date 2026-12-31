#!/usr/bin/env zsh
# M3-16: runs CollectionCountProbe, which says what it measures, after "mvn -DskipTests test-compile".
#   zsh scripts/research/collection_count.sh <empty directory> <collections> <small|large>
# The directory should be on a fast disk with 3 GB of space: on macOS a sync to the internal disk takes milliseconds.
set -eu
here=${0:A:h:h:h}
work=${1:A}
mkdir -p $work/classes $work/data
( cd $here && mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile=$work/cp.txt )
classpath=$work/classes:$here/server/target/test-classes:$here/server/target/classes:$(cat $work/cp.txt)
javac -d $work/classes -cp $classpath $here/scripts/research/CollectionCountProbe.java
java --enable-native-access=ALL-UNNAMED -Xmx1g -Dhisardb.point.storage.reserve-bytes=603979776 \
  -Dhisardb.point.storage.headroom-bytes=67108864 -Dhisardb.point.replay-debt.max-bytes=109051904 \
  -cp $classpath io.github.hisardb.point.CollectionCountProbe $work/data $2 $3
