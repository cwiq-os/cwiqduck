# Source this file to pin the in-house build toolchain.
#
# GCC 11.2, binutils and ninja are RHEL7 builds that also run on RHEL9.
# cmake and conan are per-OS: the RHEL7 cmake links against libssl.so.10,
# which does not exist on RHEL9, so RHEL9 hosts use the RHEL9 builds.

RHEL_MAJOR=$(sed -n 's/^VERSION_ID="\{0,1\}\([0-9]*\).*/\1/p' /etc/os-release 2>/dev/null)

export GCC=/tools/gcc/redhat/7/11.2.0

case "$RHEL_MAJOR" in
9)
    CMAKE_BIN=/tools/cmake/redhat/9/x86_64/3.20.5/bin
    CONAN_BIN=/tools/conan/redhat/9/x86_64/1.62.0/bin
    GIT_BIN=
    ;;
*)
    CMAKE_BIN=/tools/cmake/redhat/7/3.23.0/bin
    CONAN_BIN=/tools/conan/redhat/7/1.62.0/bin
    GIT_BIN=/tools/git/redhat/7/2.39.1/bin
    ;;
esac

export PATH=/tools/binutils/redhat/7/2.36.1/bin:$CONAN_BIN:$CMAKE_BIN:/tools/ninja/redhat/7/1.11.0/bin${GIT_BIN:+:$GIT_BIN}:$GCC/bin:/usr/bin
export LD_LIBRARY_PATH=$GCC/lib64
export CC=$GCC/bin/gcc
export CXX=$GCC/bin/g++

unset RHEL_MAJOR CMAKE_BIN CONAN_BIN GIT_BIN
