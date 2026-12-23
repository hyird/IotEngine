#include <stddef.h>
#include <stdint.h>

/* musl 的 memcmp 逐字节比较，memcpy 以 rep movsq 起步。引擎的键多为 36 字节 UUID 文本，
   采集线程约两成 CPU 耗在这两处；静态链接时以下定义取代 libc 的同名成员。仅用于 x86-64。 */

typedef uint64_t word __attribute__((may_alias, aligned(1)));
typedef uint32_t half __attribute__((may_alias, aligned(1)));
typedef uint16_t pair __attribute__((may_alias, aligned(1)));
typedef uint64_t block __attribute__((vector_size(16), may_alias, aligned(1)));

/* 首尾各取一段并允许重叠，不逐字节处理余数。先读出首尾再写，目标低于源的重叠也成立。 */
static inline void ascend(unsigned char* to, const unsigned char* from, size_t size) {
    if (size >= 2048) {
        __asm__ volatile("rep movsb" : "+D"(to), "+S"(from), "+c"(size) : : "memory");
    } else if (size >= sizeof(block)) {
        const block tail = *(const block*)(from + size - sizeof(block));
        for (size_t offset = 0; offset < size - sizeof(block); offset += sizeof(block)) {
            *(block*)(to + offset) = *(const block*)(from + offset);
        }
        *(block*)(to + size - sizeof(block)) = tail;
    } else if (size >= sizeof(word)) {
        const uint64_t head = *(const word*)from, tail = *(const word*)(from + size - sizeof(word));
        *(word*)to = head;
        *(word*)(to + size - sizeof(word)) = tail;
    } else if (size >= sizeof(half)) {
        const uint32_t head = *(const half*)from, tail = *(const half*)(from + size - sizeof(half));
        *(half*)to = head;
        *(half*)(to + size - sizeof(half)) = tail;
    } else if (size >= sizeof(pair)) {
        const uint16_t head = *(const pair*)from, tail = *(const pair*)(from + size - sizeof(pair));
        *(pair*)to = head;
        *(pair*)(to + size - sizeof(pair)) = tail;
    } else if (size) {
        *to = *from;
    }
}

void* memcpy(void* restrict target, const void* restrict source, size_t size) {
    ascend(target, source, size);
    return target;
}

void* memmove(void* target, const void* source, size_t size) {
    unsigned char* to = target;
    const unsigned char* from = source;
    if (size < sizeof(block) || (uintptr_t)to - (uintptr_t)from >= size) {
        ascend(to, from, size);
        return target;
    }
    const block head = *(const block*)from;
    for (size_t offset = size; offset > sizeof(block);) {
        offset -= sizeof(block);
        *(block*)(to + offset) = *(const block*)(from + offset);
    }
    *(block*)to = head;
    return target;
}

int memcmp(const void* left, const void* right, size_t size) {
    const unsigned char *a = left, *b = right;
    for (; size >= sizeof(word); a += sizeof(word), b += sizeof(word), size -= sizeof(word)) {
        const uint64_t x = *(const word*)a, y = *(const word*)b;
        if (x != y) {
            return __builtin_bswap64(x) < __builtin_bswap64(y) ? -1 : 1;
        }
    }
    for (; size; ++a, ++b, --size) {
        if (*a != *b) {
            return *a - *b;
        }
    }
    return 0;
}
