#!/bin/bash
# Repro: add_cluster_member accepts a bare host (port defaults to 5680), but
# promote/remove/transfer with the same bare host answer 404 "not a member".
# Cause: Raft::Status#resolve (src/lavinmq/clustering/raft/node.cr:17) matches
# the ref against the stored "host:5680" without applying Config.raft_address.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
fresh3 >/dev/null
start 4; sleep 2
echo "add 127.0.0.4:";            ctl 1 add_cluster_member 127.0.0.4; echo
wait_isr 1 127.0.0.4
echo "promote 127.0.0.4:";        ctl 1 promote_cluster_member 127.0.0.4; echo
echo "promote 127.0.0.4:5680:";   ctl 1 promote_cluster_member 127.0.0.4:5680; echo
echo "transfer --target 127.0.0.4:"; ctl 1 transfer_leadership --target 127.0.0.4; echo
echo "remove 127.0.0.4:";         ctl 1 remove_cluster_member 127.0.0.4; echo
killall_nodes
