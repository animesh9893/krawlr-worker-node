# Tor SOCKS5 proxy for Krawlr workers. Same image recipe as Jobumble's job-pipeline-tor.
FROM alpine:3.20
RUN apk add --no-cache tor curl && adduser -D -H toruser
COPY torrc /etc/tor/torrc
USER toruser
EXPOSE 9050
HEALTHCHECK --interval=30s --timeout=15s --start-period=60s \
  CMD curl -sf --socks5-hostname 127.0.0.1:9050 https://check.torproject.org/api/ip | grep -q '"IsTor":true'
CMD ["tor", "-f", "/etc/tor/torrc"]
