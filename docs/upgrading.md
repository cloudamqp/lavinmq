# Upgrading and downgrading

## Upgrading to LavinMQ 3.0

LavinMQ 3.0 removes the etcd clustering backend. Clusters elect their leader and keep the in-sync replica set (ISR) themselves, with the built-in [Raft](clustering.md) implementation that LavinMQ 2.13 introduced. A single node, and a cluster that already runs raft, upgrades like any other release. A cluster that uses etcd has to move to raft, which needs a short full cluster downtime.

| You run | Upgrade to 3.0 | Downgrade from 3.0 |
|---|---|---|
| A single node, without clustering | [In place](#single-node) | [In place](#single-node) |
| A raft cluster on 2.13 | [Rolling, no downtime](#raft-cluster-on-213) | [Rolling to 2.13, no downtime](#to-213-with-raft) |
| An etcd cluster, any 2.x | [Migrate on 2.13, then rolling](#etcd-cluster-migrate-on-213-first) (recommended), or [directly, with downtime](#etcd-cluster-directly-to-30) | [With downtime, back to etcd](#back-to-etcd) |

### What changes

- The etcd backend is removed, and with it the `[clustering]` settings `backend`, `etcd_endpoints`, `etcd_prefix` and `etcd_lease_ttl` (and their `--clustering-*` flags and `LAVINMQ_CLUSTERING_*` variables).
- With clustering enabled, `seeds` and `password` (or `password_file`) are required, see [Enabling Clustering](clustering.md#enabling-clustering).
- With clustering enabled, `backend = etcd` stops LavinMQ from starting. So do `etcd_*` settings without `seeds`, which is how an etcd node's config looks: the error points to this page. Next to `seeds`, or with clustering disabled, `backend` and `etcd_*` settings are ignored, with a warning. Remove them at your convenience.
- The leader only accepts followers that speak replication protocol version 3, the challenge-response one, which every raft node uses. Nodes before 2.13, and nodes on the etcd backend, send the clustering password in clear text, and the leader refuses them with a log line saying so.
- `advertised_uri` defaults to `tcp://<bind>:<port>`, or the hostname when `bind` is all interfaces (`::` or `0.0.0.0`). The etcd backend always used the hostname.
- `GET /api/cluster` and the other `/api/cluster` endpoints no longer return `400`. They return `404` without clustering, as before.
- The raft state (`.raft_state`), the raft protocol, the replication protocol and the data dir format are the same as in 2.13. That's what lets 2.13 and 3.0 nodes run side by side during a rolling upgrade or downgrade.

### Before you start

1. Back up the data dir of every node.
2. For a cluster, check that it has a leader and a full ISR: `lavinmqctl cluster_status` on raft, the Nodes page or `GET /api/nodes` on etcd.
3. For an etcd cluster, open the raft port (`5680` by default) between the nodes and create the shared password:

   ```sh
   openssl rand -base64 32 > /etc/lavinmq/clustering_password  # copy the same file to every node
   chown lavinmq: /etc/lavinmq/clustering_password && chmod 600 /etc/lavinmq/clustering_password
   ```

### Single node

Stop LavinMQ, install 3.0 and start it. There's nothing else to change.

### Raft cluster on 2.13

Upgrade one node at a time, the leader last, so the cluster keeps a leader throughout:

1. On a follower: stop LavinMQ, install 3.0 and start it. Wait until `lavinmqctl cluster_status` shows it in the ISR and caught up before you move on to the next one.
2. When only the leader runs 2.13, hand leadership to an upgraded node: `lavinmqctl transfer_leadership --target <address> --wait`. The old leader continues as a follower.
3. Upgrade the old leader like the other followers.
4. Remove `backend` and any `etcd_*` settings from the configs, which 3.0 warns about.

Don't change the cluster's membership (`add_cluster_member`, `promote_cluster_member`, `remove_cluster_member`) until every node runs 3.0.

### etcd cluster: migrate on 2.13 first

Recommended, as LavinMQ 2.13 reads the ISR from etcd when it migrates, so the first raft leader is always a node that has every confirmed message, whichever nodes still have data.

1. Upgrade the cluster to the latest 2.13 release, still on etcd. 2.13 speaks the replication protocol of earlier 2.x releases, so this is a rolling upgrade, followers first and the leader last.
2. Migrate to raft as described in the 2.13 docs, under [Migrating from etcd to raft](https://github.com/cloudamqp/lavinmq/blob/v2.13.0/docs/clustering.md#migrating-from-etcd-to-raft). This takes a short full cluster downtime.
3. When `lavinmqctl cluster_status` shows a leader and a full ISR, remove `etcd_endpoints` and `etcd_prefix` from the configs. Etcd can then be shut down.
4. Upgrade to 3.0 as for a [raft cluster on 2.13](#raft-cluster-on-213).

### etcd cluster: directly to 3.0

Without the step through 2.13, 3.0 can't tell from etcd which nodes have current data. You tell it instead, by keeping the data of the leader only. Until the other nodes have synced from it, only the leader can lead, so if it goes down the cluster waits for it to come back.

1. While the cluster runs, note which node leads: `etcdctl get --prefix lavinmq/leader` (with your `etcd_prefix`), or the Nodes page.
2. Stop the followers, then the leader, so the leader has every confirmed message.
3. Empty the data dir of every node but the leader (keep the directory, its owner and its mode). They sync everything from the leader.
4. Install 3.0 on every node. In `[clustering]` remove `etcd_endpoints`, `etcd_prefix`, `etcd_lease_ttl` and `backend`, and add `seeds` (every node) and `password_file` (or `password`). Check `bind`: it must be an address the other nodes can reach.
5. Start all nodes. A node with no raft state doesn't know whether its data is current, so the nodes wait until every seed is up, and then the only one with broker data becomes the first leader (see [Forming a cluster](clustering.md#forming-a-cluster)). The others sync from it.
6. Check with `lavinmqctl cluster_status` that every node is in the ISR. The `.clustering_id` files from etcd aren't used any more and can be deleted.

### When an upgrade goes wrong

- **`clustering etcd_endpoints, etcd_prefix set but no seeds: the etcd backend was removed in LavinMQ 3.0`** or **`clustering backend 'etcd' isn't supported`** at startup: the node still has its etcd config. Follow one of the etcd paths above.
- **`No first leader: several seeds have broker data but no election state`** in the log: more than one node kept its data dir on the direct path. Stop all nodes, keep the data dir of the former leader, empty the others and start them again.
- **`No first leader yet: waiting to hear from every seed`** in the log: a node in `seeds` isn't up, or the nodes can't reach each other on the raft port. Every seed has to be up for the first leader.
- **`Follower speaks replication protocol version 1`** (or `2`) on the leader: a follower runs a release before 2.13, or the etcd backend. Upgrade it.
- **`Leader only supports replication protocol version 1, refusing to send it the password`** on a follower: it found a leader before 2.13, or something else listening at the leader's address. Check that every node runs 2.13 with raft or later.

## Downgrading from LavinMQ 3.0

3.0 doesn't change the data dir format, so a downgrade keeps the broker data. Only 2.13 also has raft, so where you can go without downtime depends on that.

### Single node

Stop LavinMQ, install the earlier release and start it. Any 2.x release that runs on a data dir written by 2.13 runs on one written by 3.0.

### To 2.13 with raft

The reverse of the rolling upgrade, with the same configs: 2.13 picks raft because `seeds` are set.

1. Downgrade one follower at a time to the latest 2.13 release. Wait until each is back in the ISR and caught up.
2. `lavinmqctl transfer_leadership --target <a downgraded node> --wait`
3. Downgrade the old leader.

Downgrade to 2.13 only: releases before it don't have raft, and their followers aren't accepted by a 3.0 or 2.13 raft leader.

### Back to etcd

To an etcd backend, on 2.13 or an earlier release. This takes a full cluster downtime, as a cluster can't run with both backends.

1. Set up etcd.
2. Note the leader (`lavinmqctl cluster_status`). Stop the followers, then the leader.
3. If etcd still has `{etcd_prefix}/isr` from before a migration, delete it (`etcdctl del lavinmq/isr`): it may list nodes that are no longer in sync.
4. On every node, install the earlier release, delete `.raft_state` from the data dir, and in `[clustering]` remove `seeds`, `password`, `password_file` and the other raft settings and set `etcd_endpoints` and `etcd_prefix`. On 2.13 you can set `backend = etcd` instead of removing `seeds`.
5. Start the former leader first, then the other nodes once it has been elected. They sync from it.

## Compatibility between versions

| | 2.12 and earlier | 2.13 | 3.0 |
|---|---|---|---|
| etcd backend | yes | yes | no |
| Raft backend | no | yes | yes |
| Replication protocol | 1 or 2 | 1–3 on etcd, 3 on raft | 3 |
| `.raft_state` version | — | 6 | 6 |
| Data dir schema (`schema_version`) | 4 | 4 | 4 |

Nodes of different versions only run side by side for the duration of a rolling upgrade or downgrade, between 2.13 and 3.0 on raft, or between earlier 2.x releases and 2.13 on etcd.
