"""Short, shared prompts for starting a fresh quota window."""

import random
import threading


REFRESH_TOPICS = (
    # Operating systems
    "what a process ID identifies",
    "what a thread shares with other threads in the same process",
    "what happens during a context switch",
    "what a system call is",
    "what a file descriptor represents",
    "why pipes connect two processes",
    "what an exit status communicates",
    "what a mutex protects",
    "what a deadlock is",
    "how round-robin CPU scheduling works",
    # Memory and storage
    "what a page fault means",
    "how virtual memory addresses differ from physical addresses",
    "what a memory page is",
    "what swapping means",
    "what a page cache stores",
    "what a buffer does in an I/O operation",
    "what an inode stores",
    "what distinguishes a symbolic link from a hard link",
    "what a filesystem journal records",
    "why SSDs use wear leveling",
    # Networking
    "what an IP subnet mask represents",
    "what a default network gateway does",
    "what a MAC address identifies",
    "what a DNS A record contains",
    "why DNS records have a TTL",
    "what DHCP assigns to a device",
    "what a TCP port identifies",
    "why TCP acknowledgments are sent",
    "how UDP differs from TCP in delivery guarantees",
    "what a packet's TTL prevents",
    # Web protocols
    "what an HTTP 304 response means",
    "what distinguishes HTTP 401 from HTTP 403",
    "how an HTTP ETag identifies a resource version",
    "what the HTTP Cache-Control max-age directive means",
    "what the Secure attribute on an HTTP cookie does",
    "what a browser origin consists of",
    "what an HTTP redirect tells a client",
    "why a WebSocket connection is bidirectional",
    "what the path component of a URL identifies",
    "what percent-encoding represents in a URL",
    # Data structures and algorithms
    "how a stack orders its elements",
    "how a queue orders its elements",
    "what a hash collision is",
    "how a circular buffer reuses its slots",
    "how a linked list connects adjacent elements",
    "why binary search requires ordered data",
    "what a stable sort preserves",
    "how a min-heap makes its smallest element accessible",
    "what it means for a lookup to take constant time",
    "what a breadth-first traversal visits first",
    # Databases
    "what a primary key identifies",
    "what a foreign key references",
    "how a LEFT JOIN handles a row with no match",
    "what a UNIQUE constraint enforces",
    "what an index helps a database find",
    "what atomicity means for a transaction",
    "what a transaction rollback does",
    "why SQL NULL differs from an empty string",
    "what DISTINCT removes from a query result",
    "how GROUP BY collects rows for aggregation",
    # Programming and development tools
    "what a compiler does with source code",
    "what a linker combines",
    "what a debugger breakpoint does",
    "what a stack trace shows",
    "what short-circuit evaluation does",
    "how pass-by-value supplies an argument",
    "what a garbage collector reclaims",
    "what a Git commit records",
    "what a Git branch points to",
    "what a merge conflict means",
    # Computer architecture
    "what a CPU register stores",
    "what a CPU cache line is",
    "what a CPU interrupt signals",
    "what a timer interrupt lets an operating system do",
    "what endianness determines for a multibyte value",
    "what an instruction opcode specifies",
    "what binary overflow means for an unsigned integer",
    "why floating-point values cannot represent every decimal fraction exactly",
    "what a parity bit can detect",
    "what the CPU instruction pointer points to",
    # Services and messaging
    "what a load balancer distributes",
    "what a service health check measures",
    "what a request timeout limits",
    "what retry backoff changes between attempts",
    "what an idempotent request means",
    "what acknowledging a queued message signals",
    "what a dead-letter queue holds",
    "how publish-subscribe delivery differs from a work queue",
    "what a correlation ID links together",
    "what a circuit breaker does after repeated request failures",
    # Encodings and integrity
    "what ASCII assigns numbers to",
    "why UTF-8 uses a variable number of bytes per code point",
    "what a Unicode code point represents",
    "how Base64 represents binary data",
    "what a byte order mark indicates",
    "what a checksum can detect",
    "what a cryptographic hash returns",
    "what a password salt is for",
    "what a digital signature verifies",
    "what lossless compression preserves",
)

_lock = threading.Lock()
_remaining: list[str] = []
_previous: str | None = None


def next_refresh_prompt() -> str:
    global _previous
    with _lock:
        if not _remaining:
            _remaining.extend(REFRESH_TOPICS)
            random.shuffle(_remaining)
            if _remaining[-1] == _previous:
                _remaining[-1], _remaining[0] = _remaining[0], _remaining[-1]
        _previous = _remaining.pop()
        return f"Explain {_previous}. Answer in one or two short sentences using general knowledge only. Do not use tools.{random.randrange(1000):03d}"
