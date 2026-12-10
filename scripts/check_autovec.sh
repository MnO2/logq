#!/bin/bash
# Verify that critical SIMD kernels produce vector instructions on the host architecture
# (x86_64 AVX2 or arm64/aarch64 NEON).
# Run with: bash scripts/check_autovec.sh
set -euo pipefail

ARCH=$(uname -m)
case "$ARCH" in
    x86_64|amd64)
        TARGET_FLAGS="-C target-cpu=x86-64-v3"
        LABEL="x86_64 AVX2"
        CMP_PATTERN='vpcmp|vcmp'
        ARITH_PATTERN='vpmull|vpmadd|vpadd|vpmuludq'
        BIT_PATTERN='vpand|vpor|vpxor'
        ;;
    arm64|aarch64)
        TARGET_FLAGS="-C target-cpu=native"
        LABEL="aarch64 NEON"
        CMP_PATTERN='cm(eq|gt|ge|hi|hs)\.'
        ARITH_PATTERN='(add|sub|mul|mla)\.(2d|4s|8h|16b)'
        BIT_PATTERN='(and|orr|eor|bic)\.(8b|16b)'
        ;;
    *)
        echo "ERROR: Unsupported architecture '$ARCH' (expected x86_64 or arm64/aarch64)"
        exit 1
        ;;
esac

echo "Compiling with $LABEL target and assembly output..."
RUSTFLAGS="--emit=asm $TARGET_FLAGS" cargo build --release --lib 2>/dev/null

ASM_FILE=$(ls -t target/release/deps/logq-*.s 2>/dev/null | head -1 || true)
if [ -z "$ASM_FILE" ]; then
    echo "ERROR: No assembly file found in target/release/deps/"
    exit 1
fi

echo "Checking for $LABEL vector instructions in $ASM_FILE..."

CMP_COUNT=$(grep -Ec "$CMP_PATTERN" "$ASM_FILE" || true)
echo "  Vector comparison instructions: $CMP_COUNT"

ARITH_COUNT=$(grep -Ec "$ARITH_PATTERN" "$ASM_FILE" || true)
echo "  Vector arithmetic instructions: $ARITH_COUNT"

BIT_COUNT=$(grep -Ec "$BIT_PATTERN" "$ASM_FILE" || true)
echo "  Vector bitwise instructions: $BIT_COUNT"

FAILED=0
if [ "$CMP_COUNT" -eq 0 ]; then
    echo "ERROR: No vector comparison instructions found."
    FAILED=1
fi
if [ "$ARITH_COUNT" -eq 0 ]; then
    echo "ERROR: No vector arithmetic instructions found."
    FAILED=1
fi
if [ "$BIT_COUNT" -eq 0 ]; then
    echo "ERROR: No vector bitwise instructions found."
    FAILED=1
fi
if [ "$FAILED" -ne 0 ]; then
    echo "Auto-vectorization check failed."
    exit 1
fi

echo "Auto-vectorization verified ($LABEL)."
