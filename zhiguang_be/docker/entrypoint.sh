#!/bin/sh
set -eu

keys=/var/lib/zhiguang/keys
umask 077
if [ ! -s "$keys/private.pem" ]; then
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$keys/private.pem.tmp"
    mv "$keys/private.pem.tmp" "$keys/private.pem"
fi
if [ ! -s "$keys/public.pem" ]; then
    openssl pkey -in "$keys/private.pem" -pubout -out "$keys/public.pem.tmp"
    mv "$keys/public.pem.tmp" "$keys/public.pem"
fi

exec java -jar /app/app.jar "$@"
