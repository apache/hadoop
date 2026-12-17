<!---
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

<!-- SPDX-License-Identifier: Apache-2.0 -->

Advisory primary datacenter preference
======================================

Scope and invariants
---------------------

The experimental DFSZKFailoverController preference gives NameNodes in a
configured primary datacenter an opportunity to win automatic promotion before
candidates elsewhere. All configured healthy Standbys remain eligible. It
never grants write authority, changes ZooKeeper voting, relaxes fencing or
changes the JournalNode majority required for writes.

This is advisory election preference. Continued writing in an isolated primary
site depends on actual placement and health of a ZooKeeper majority, a
JournalNode majority and sufficient DataNodes in that site. DC labels do not
prove that those requirements are met. Two sites cannot both receive an
independent writer after partition. This option is not multi-master HDFS.

Configuration
--------------

Set the same logical topology and preference settings on every participating
ZKFC. Labels are trusted operator configuration on the server hosts; they are
not taken from a client's routing claims or inferred from rack names.

```xml
<property>
  <name>dfs.ha.primary.datacenter.preference.enabled.ns</name>
  <value>true</value>
</property>
<property>
  <name>dfs.ha.primary.datacenter.ns</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.ha.primary.datacenter.preference.period.ns</name>
  <value>5s</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn0</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn1</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn2</name>
  <value>dc2</value>
</property>
```

| Property | Default | Meaning |
| --- | --- | --- |
| `dfs.ha.primary.datacenter.preference.enabled[.NS]` | false | Enable advisory automatic-promotion preference |
| `dfs.ha.primary.datacenter[.NS]` | unset | Primary label, required when enabled |
| `dfs.ha.primary.datacenter.preference.period[.NS]` | 5000ms | Advisory yield window, 1..60000 ms when enabled |
| `dfs.namenode.datacenter.NS.NN_ID` | unset | Required for every configured NN when enabled |

Nameservice-specific values override global defaults, including enabled=false.
Missing primary/local identity, incomplete labels, a primary label with no NN,
and an out-of-range period are rejected when enabled. Disabled mode ignores
incomplete preference topology. This policy does not enforce two primary NNs;
that is a separate deployment/availability requirement of the proposed two-site
profile. It also does not validate JN/ZK/DN physical placement.

Admission algorithm
--------------------

The elector obtains the normal exclusive ZooKeeper election lock. Before any
old-Active fencing, breadcrumb mutation or Active transition, it invokes an
optional nonblocking application admission callback. Existing implementations
have a default no-op callback. DFSZKFailoverController checks the preference:

* A primary-site candidate proceeds immediately through ordinary fencing and
  promotion. No additional RPC or background probe is introduced.
* A candidate outside the primary starts one monotonic yield window at its
  first promotion attempt and declines promotion while the window remains.
  The existing election-failure path releases its ZooKeeper session/lock,
  sleeps the existing retry interval and rejoins. It does not sleep while
  retaining the election lock for the preference period.
* Failed attempts do not restart that same window. Once it expires, the
  secondary candidate proceeds even if the primary candidates never joined,
  are not healthy or cannot complete promotion. Existing safety checks still
  decide whether promotion is possible.
* After observing another election owner through the Standby callback for at
  least one preference period, a later winning attempt may start a fresh
  window. That observation is consumed once. Brief contender churn does not
  extend an existing window. Neutral/disconnected observation clears evidence
  of stable ownership without extending the window.

The stable-owner observation is the elector's local callback history, not a
certificate that another NN was writable or held a journal quorum. It is only
used for advisory preference. Very fast failovers, callback uncertainty,
mixed versions and long competing ownership can affect which site wins.
There is no strict site-order guarantee or global failover-time bound.
The preference period adds to ordinary election retry, RPC, fencing and
recovery times; it may deliberately delay secondary takeover when primary
nodes are unavailable.

Existing healthy Active nodes are not preempted when a primary NN returns.
An explicitly authorized graceful failover bypasses this preference while its
request is in progress, preserving administrative choice. It still uses normal
eligibility, authentication, election, graceful demotion/fencing and promotion.
This does not authorize direct manual transitions outside existing HA rules.

Relationship to readable replicas and block placement
------------------------------------------------------

This flag is independent of experimental readable-Standby flags. It changes
only automatic promotion admission; it does not change metadata read alignment,
msync, tokens, DataNode selection or data durability. Ordinary clients and
feature-off baselines can use the same preference policy.

For two datacenters, primary-local quorum placement is required separately if
DC1 must continue writing after link loss. For three datacenters, adding a
read replica does not manufacture an extra journal vote or an extra block
copy. RF=3 1+1+1 versus optional stronger local protection remains the block
placement/delivery policy's responsibility.

Tests and remaining work
-------------------------

A controlled-clock policy suite checks bounded deferral, exact expiry,
consumed stable-owner observations, brief churn, neutral observation,
configuration validation and nameservice overrides. An elector test checks
that admission rejection invokes neither fencing nor promotion/breadcrumb
lookup and follows the existing rejoin path.

Real local three-NN/JN/ZKFC tests start secondary NN2's controller first and
observe deferral before starting primary NN0. They exercise automatic takeover
inside primary, continued secondary eligibility when primary controllers are
withdrawn, returning primary without forced failback and explicit graceful
failover overriding preference. Each has a readable-Standby feature-off
baseline. Existing elector/ZKFC tests remain part of qualification.

These are not physical datacenter partitions or production quorum-placement
certification. Distributed/asymmetric partitions, Kerberos during these faults,
long-run fairness, full compatibility/rolling-upgrade and performance remain
separate validation. All ZKFCs must use consistent preference configuration;
old controllers can win without applying this optional policy.
