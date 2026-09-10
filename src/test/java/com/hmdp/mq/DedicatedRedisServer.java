package com.hmdp.mq;

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * 专用临时 Redis 测试服务器（仅测试用，seckill-fix-02 Lua 契约测试隔离载体）。
 * <p>
 * 隔离方式（与业务实例 6379+密码 完全无关）：
 * - 独立端口：系统分配的空闲端口
 * - 独立数据目录：系统临时目录下新建，测试结束清理
 * - 关闭持久化：--save "" --appendonly no
 * - 仅绑定 127.0.0.1、单数据库、无密码
 * - 由测试启动和关闭（{@link #start()} / {@link #stop()}）
 * <p>
 * 可执行文件定位顺序：
 * 1. 系统属性 {@code seckill.redis.server} 指定的路径（如 -Dseckill.redis.server=E:/Redis/redis-server.exe）
 * 2. PATH 中的 redis-server（探测 redis-server --version 能否执行）
 * <p>
 * 未找到时 {@link #locateExecutable()} 返回 null，由测试方通过 JUnit assumption
 * 如实标记跳过——不得用 mock 冒充真实 Lua 验证。
 */
final class DedicatedRedisServer {

    private final String executable;
    private Process process;
    private Path dataDir;
    private int port = -1;

    DedicatedRedisServer(String executable) {
        this.executable = executable;
    }

    /** 定位 redis-server 可执行文件；找不到返回 null（不抛异常，由测试决定如何处置）。 */
    static String locateExecutable() {
        String explicit = System.getProperty("seckill.redis.server");
        if (explicit != null && !explicit.trim().isEmpty()) {
            Path p = Paths.get(explicit.trim());
            if (!Files.isRegularFile(p)) {
                throw new IllegalStateException("seckill.redis.server 指定的文件不存在: " + explicit);
            }
            return p.toAbsolutePath().toString();
        }
        // PATH 探测：redis-server --version 可执行即视为可用
        for (String candidate : new String[]{"redis-server", "redis-server.exe"}) {
            Process probe = null;
            try {
                probe = new ProcessBuilder(candidate, "--version").redirectErrorStream(true).start();
                boolean finished = probe.waitFor(10, TimeUnit.SECONDS);
                if (finished && probe.exitValue() == 0) {
                    return candidate;
                }
            } catch (IOException e) {
                // PATH 中不存在该候选，继续
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            } finally {
                if (probe != null) {
                    probe.destroyForcibly();
                }
            }
        }
        return null;
    }

    /** 启动专用实例并等待端口就绪（最长约 15 秒，失败时销毁进程并抛出含日志路径的异常）。 */
    void start() throws IOException, InterruptedException {
        port = findFreePort();
        dataDir = Files.createTempDirectory("seckill-compensate-lua-test");
        Path logFile = dataDir.resolve("redis-server.log");
        ProcessBuilder pb = new ProcessBuilder(
                executable,
                "--port", String.valueOf(port),
                "--bind", "127.0.0.1",
                "--protected-mode", "no",
                "--dir", dataDir.toAbsolutePath().toString(),
                "--save", "",
                "--appendonly", "no",
                "--databases", "1",
                "--logfile", logFile.toAbsolutePath().toString());
        pb.redirectErrorStream(true);
        process = pb.start();
        awaitPortReady(15, TimeUnit.SECONDS, logFile);
    }

    int port() {
        if (port < 0) {
            throw new IllegalStateException("专用 Redis 尚未启动");
        }
        return port;
    }

    Path dataDir() {
        return dataDir;
    }

    /** 关闭实例并尽力清理数据目录（Windows 句柄释放可能延迟，清理失败不抛出）。 */
    void stop() {
        if (process != null) {
            process.destroy();
            try {
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
            process = null;
        }
        if (dataDir != null) {
            try (java.util.stream.Stream<Path> walk = Files.walk(dataDir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            } catch (IOException ignored) {
                // 尽力清理；失败不影响测试结论
            }
            dataDir = null;
        }
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void awaitPortReady(long timeout, TimeUnit unit, Path logFile)
            throws IOException, InterruptedException {
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadlineNanos) {
            if (process == null || !process.isAlive()) {
                break;  // 进程提前退出，直接走超时分支给出日志
            }
            try (Socket socket = new Socket()) {
                socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 300);
                return;  // 端口已接受连接，视为就绪
            } catch (IOException e) {
                // 尚未就绪，等待后重试
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
        String logTail = "";
        try (InputStream in = Files.newInputStream(logFile)) {
            byte[] buf = new byte[4096];
            int n = in.read(buf);
            if (n > 0) {
                logTail = new String(buf, 0, n, java.nio.charset.StandardCharsets.UTF_8);
            }
        } catch (IOException ignored) {
            // 日志不可读时仅省略 tail
        }
        stop();
        throw new IOException("专用 Redis 在 15 秒内未就绪，redis-server.log tail: " + logTail);
    }
}
