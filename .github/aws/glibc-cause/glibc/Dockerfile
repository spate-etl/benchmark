# glibc 2.41 as released, and with upstream cd33535002 alone on top. One build
# tree, so the two differ by that commit only.
FROM debian:trixie-slim AS build
RUN apt-get update -qq && apt-get install -y -qq build-essential bison gawk python3 xz-utils curl ca-certificates patch >/dev/null
WORKDIR /w
RUN curl -fsSLO https://ftp.gnu.org/gnu/glibc/glibc-2.41.tar.xz && tar xf glibc-2.41.tar.xz && mkdir b
COPY realloc-free-to-arena.patch /w/
RUN cd b && ../glibc-2.41/configure --prefix=/usr --disable-werror --libdir=/usr/lib/$(uname -m)-linux-gnu >/w/configure.log && make -s -j8 >/w/make1.log 2>&1 && make -s install DESTDIR=/out/plain >/w/inst1.log 2>&1
RUN cd glibc-2.41 && patch -p1 < ../realloc-free-to-arena.patch && cd ../b && make -s -j8 >/w/make2.log 2>&1 && make -s install DESTDIR=/out/backport >/w/inst2.log 2>&1
RUN cd /out && for v in plain backport; do mkdir -p /pick/$v && find $v \( -name 'libc.so.6' -o -name 'ld-linux*.so.*' -o -name 'libm.so.6' -o -name 'libpthread.so.0' -o -name 'libdl.so.2' -o -name 'librt.so.1' \) -exec cp -L {} /pick/$v/ \; ; done; sha256sum /pick/*/libc.so.6; ls /pick/plain
