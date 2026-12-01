#!/bin/sh
# data/ was transferred as its contents; produce an output directory.
mkdir -p outdir/nested
cat a.txt b.txt > outdir/joined.txt
echo deep > outdir/nested/deep.txt
