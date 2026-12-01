#!/bin/bash

./tail_pds_log.sh | grep --line-buffered 'END REQUEST' | sed -u -E \
  -e 's/(\[END REQUEST\] \[)200( +\()/\1   \2/' \
  -e 's/(\[END REQUEST\] \[[0-9 ]{3} )\( */\1        /' \
  -e 's/(\[END REQUEST\] \[[0-9 ]{3} ) {8}([0-9]{6,}\.[0-9] ms)\)\]/\1\2]/' \
  -e 's/(\[END REQUEST\] \[[0-9 ]{3} ) *(.{8} ms)\)\]/\1\2]/' \
  -e 's#( (GET|POST|PUT|DELETE|PATCH)) +(/)#\1 \3#' \
  -e 's# (GET|PUT) (/[^ ]*)# \1  \2#' \
  -e 's#(\[END REQUEST\] \[[^]]+\] )([^ ]{1,14}) +((GET|POST|PUT|DELETE|PATCH) +/)#\1\2               \3#' \
  -e 's#(\[END REQUEST\] \[[^]]+\] )(.{15}) +((GET|POST|PUT|DELETE|PATCH) +/)#\1\2 \3#' \
  -e 's#( (GET|POST|PUT|DELETE|PATCH) +/[^ ]*).*#\1#'