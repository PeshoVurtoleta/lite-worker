cd "$(dirname "$0")"; unset NODE_OPTIONS; S=$1; shift; for e in "$@"; do VERIFY_ENGINE=$e perl -e 'alarm 110; exec @ARGV' node $S.mjs > out-$S-$(basename $e .js).txt 2>&1 & done; wait
for e in "$@"; do echo "== $e"; sed 's/","/"\n   "/g' out-$S-$(basename $e .js).txt; done
