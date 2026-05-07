# Cherry Servers — Single-flow TCP egress capped ~120 Mbps

**Subject:** Single-flow TCP egress capped ~120 Mbps — request shaping/QoS clarification

**Server:** blockmachine (84.32.188.75), AS59642
**Time of test:** 2026-05-05 ~14:00 EEST

## Summary

Single-stream TCP downloads from this server cap consistently around 120 Mbps,
despite a clean network path with ~9 ms RTT to the remote endpoint. The same
file fetched from the same source IP, at the same time, from a different
European provider (Netcup, Nuremberg, AS197540) reaches ~300 Mbps on a single
flow. The signature on our side is consistent with per-flow egress shaping
inside your network rather than a path-level bandwidth or loss issue.

## Test setup

Both servers fetched identical content from the same Solana snapshot peer:

```sh
wget --trust-server-names http://57.129.84.83:8901/snapshot.tar.bz2
# 115 GB file, single HTTP/TCP connection, OVH AS16276, Frankfurt
```

Result:

- Cherry Servers (Frankfurt, this box): **~120 Mbps** sustained
- Netcup (Nuremberg): **~300 Mbps** sustained

## Path evidence (clean — does not explain the gap)

`mtr -wzbc 100 57.129.84.83` from this server:

```
  1. AS59642  ip-84-32-186-97...   0.0% loss  0.2 ms
  2. AS59642  ip-84-32-186-65...   0.0% loss  0.7 ms
  3. AS59642  ip-84-32-102-28...   0.0% loss  0.3 ms
  4. AS59642  ip-84-32-102-27...   0.0% loss  0.3 ms
  9. AS16276  37.59.16.44          0.0% loss 11.8 ms
 13. AS16276  57.129.84.83         0.0% loss  9.2 ms
```

Zero ICMP loss, low RTT, no asymmetry suggesting transit congestion.

## In-flow TCP evidence (suggests egress shaping)

`ss -tin` during the wget transfer:

```
ESTAB 84.32.188.75:46188  57.129.84.83:8901
  cubic rtt:9.889/4.116 minrtt:9.034 rcv_rtt:23.33
  rcv_ooopack:1066  segs_in:125409   (~0.85% reorder/loss)
  rcv_wnd:21362688
  delivery_rate 1282264bps
```

Two indicators inconsistent with the clean MTR:

1. **`rcv_ooopack: 1066`** out-of-order segments out of ~125k.
   ICMP showed 0% loss, but the actual TCP flow is seeing reorder/loss
   events at ~0.85%. CUBIC at the sender treats these as congestion and
   reduces cwnd, which caps single-flow throughput.

2. **`rcv_rtt` (23 ms) is 2.5× `minrtt` (9 ms)** during transfer.
   This is queueing latency under load — a classic signature of a
   token-bucket / policer shaping egress and drop-tailing into a buffer.

The combination (clean ICMP path + sustained reorder + RTT inflation under
load + suspiciously round throughput ceiling) points to a per-flow rate
limit applied somewhere inside AS59642 egress, not a path issue and not
the remote sender.

## Questions

1. Is there a per-flow or per-connection egress shaping/policer applied to
   this server's plan? If so, at what rate?
2. Is there an aggregate egress cap on this plan, and what is it?
3. Is the shaping configurable, removable, or upgradeable on a higher tier?
4. Is the behavior region-specific (Frankfurt PoP) or platform-wide?

We have a workload (Solana snapshot ingest, 115 GB single-HTTP-flow per
fetch) where parallel-range download is not the desired primary path. A
clear answer on the shaping policy lets us either tune the workload, move
to a plan that doesn't apply it, or relocate.

Happy to provide raw mtr / ss / tcpdump captures on request.
