package dev.abradee.Handlers;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.DatagramPacket;

import java.net.InetSocketAddress;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@ChannelHandler.Sharable
public class UdpSessionLimitHandler extends SimpleChannelInboundHandler<DatagramPacket> {

    private final ConcurrentHashMap<InetSocketAddress, Long> activeSessions = new ConcurrentHashMap<>();
    private final AtomicInteger maxSessions;
    private final long sessionTimeoutMs;

    public UdpSessionLimitHandler(int maxSessions, long sessionTimeoutMs) {
        this.maxSessions = new AtomicInteger(maxSessions);
        this.sessionTimeoutMs = sessionTimeoutMs;
    }

    public void setMaxSessions(int newMax) {
        this.maxSessions.set(newMax);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) throws Exception {
        long now = System.currentTimeMillis();
        InetSocketAddress sender = packet.sender();

        // Clean expired sessions
        activeSessions.entrySet().removeIf(entry -> (now - entry.getValue()) > sessionTimeoutMs);

        // Check if sender is an existing active session or if space is available
        boolean isKnownSender = activeSessions.containsKey(sender);
        if (!isKnownSender && activeSessions.size() >= maxSessions.get()) {
            // Drop packet from new client when max active sessions reached
            return;
        }

        // Update sender activity timestamp
        activeSessions.put(sender, now);

        // Pass packet down the pipeline to UdpServerHandler
        ctx.fireChannelRead(packet.retain());
    }
}