# FireSync VPC Networking and Transport Security Guide

This guide describes how to run FireSync inside a private Google Cloud VPC with no public IP addresses, least-privilege firewall rules, and end-to-end TLS 1.2+ transport encryption.

## Reference Private Architecture

```mermaid
flowchart LR
    OP["Operator Workstation"] -->|"IAP TCP Tunnel (35.235.240.0/20 -> TCP 22)"| VM["Private FireSync GCE VM (no external IP)"]
    VM -->|"Private Google Access (TCP 443, TLS 1.2+)"| FS["Firestore MongoDB-Compatible API (*.firestore.goog:443)"]
    VM -->|"VPC Peering / PSC / Cloud VPN (TCP 27017, TLS 1.2+)"| MDB["Source MongoDB Cluster"]
```

In this topology:
- The FireSync VM has **no external IP address** and accepts **no public internet ingress**.
- Operator SSH runs exclusively through **Identity-Aware Proxy (IAP)**.
- Egress to Cloud Firestore stays on Google's private network via **Private Google Access** (or **Private Service Connect / VPC Service Controls** restricted VIPs).
- Connectivity to source MongoDB runs over **VPC Network Peering**, **Private Service Connect**, or **Cloud VPN / Cloud Interconnect**.

## 1. Private GCE VM and Private Google Access

### Enable Private Google Access on the subnet

Allow private-IP VMs in your migration subnet to reach Google APIs (`*.firestore.goog:443`) without an external IP:

```bash
export PROJECT_ID="your-gcp-project"
export REGION="us-central1"
export ZONE="us-central1-a"
export NETWORK="your-vpc"
export SUBNET="your-subnet"
export VM_NAME="firesync-vm"
export SA_EMAIL="firesync-vm@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud compute networks subnets update "$SUBNET" \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --enable-private-ip-google-access
```

### Provision a private-IP-only FireSync VM

Pass `--no-address` (and omit `access_config {}` in Terraform) so the VM receives only an internal VPC IP:

```bash
gcloud compute instances create "$VM_NAME" \
  --project="$PROJECT_ID" \
  --zone="$ZONE" \
  --machine-type=n2-highmem-64 \
  --image-family=ubuntu-2404-lts-amd64 \
  --image-project=ubuntu-os-cloud \
  --boot-disk-size=500GB \
  --boot-disk-type=pd-ssd \
  --network-interface=subnet="$SUBNET",no-address,nic-type=GVNIC \
  --network-performance-configs=total-egress-bandwidth-tier=TIER_1 \
  --service-account="$SA_EMAIL" \
  --scopes=cloud-platform \
  --tags=firesync-runner
```

> [!NOTE]
> If the VM also needs to download the release archive from GitHub or download Go without an external IP, temporarily attach Cloud NAT during installation or build the FireSync binary on an isolated build machine and copy the binary to the private VM over IAP (`gcloud compute scp --tunnel-through-iap`).

### VPC Service Controls and Restricted VIPs

Firestore with MongoDB compatibility (`*.firestore.goog`) uses a dedicated Private Google Access domain and IP range separate from `*.googleapis.com` (see [Configure Private Google Access for Firestore with MongoDB compatibility](https://cloud.google.com/firestore/mongodb-compatibility/docs/configure-private-google-access)):

- **Default Private Google Access (`firestore.goog`)**: Routes to `136.124.0.0/23` (traffic from Private Google Access VMs stays on Google's network).
- **VPC Service Controls / Restricted VIP (`restricted.firestore.goog`)**: Create a private Cloud DNS zone for `firestore.goog.` with an `A` record for `restricted.firestore.goog` pointing to `199.36.153.2` and `199.36.153.3` (`199.36.153.2/31`), plus a wildcard `CNAME` record for `*.firestore.goog` pointing to `restricted.firestore.goog`. Ensure a VPC route exists for `199.36.153.2/31` via `default-internet-gateway` (`default-internet-gateway` stays internal to Google's network when paired with Private Google Access).
- **Standard Google APIs (`*.googleapis.com`)**: If your VM also calls `*.googleapis.com` inside a VPC Service Controls perimeter, configure private Cloud DNS for `*.googleapis.com` pointing to `restricted.googleapis.com` (`199.36.153.4/30`, versus `199.36.153.8/30` for `private.googleapis.com`) with a corresponding VPC route via `default-internet-gateway`.

## 2. Private Connectivity to Source MongoDB

Choose the private connectivity pattern that matches where your source MongoDB cluster runs:

- **Self-managed MongoDB in another GCP VPC**: Connect the FireSync VPC and the MongoDB VPC with **VPC Network Peering** (or Shared VPC) and route FireSync traffic to the internal replica-set or `mongos` hostnames/CIDRs.
- **MongoDB Atlas on GCP**: Use **Atlas Private Endpoints (Private Service Connect)** so Atlas `mongodb+srv://` endpoints resolve to private RFC 1918 addresses inside your VPC, and add your FireSync VM subnet or NAT range to Atlas **IP Access List / Network Access** if applicable.
- **On-premises or other cloud MongoDB**: Connect over **HA Cloud VPN** or **Cloud Interconnect** with private BGP routes advertising your MongoDB subnet CIDRs.

Ensure DNS resolution from the FireSync VM returns private IP addresses for every replica set member or `mongos` host listed by `rs.conf()` / `ismaster` / `hello` — MongoDB drivers reconnect directly to the member hostnames returned by topology discovery.

## 3. Authorized Networks and Least-Privilege Firewall Rules

Apply target-tagged firewall rules (`firesync-runner`) to restrict both ingress and egress:

### Allow SSH only via Identity-Aware Proxy (IAP)

```bash
gcloud compute firewall-rules create firesync-allow-iap-ssh \
  --project="$PROJECT_ID" \
  --network="$NETWORK" \
  --direction=INGRESS \
  --action=ALLOW \
  --rules=tcp:22 \
  --source-ranges=35.235.240.0/20 \
  --target-tags=firesync-runner
```

Connect to the VM strictly through IAP:

```bash
gcloud compute ssh "$VM_NAME" \
  --project="$PROJECT_ID" \
  --zone="$ZONE" \
  --tunnel-through-iap
```

### Scope egress to Firestore and source MongoDB

Replace `<SOURCE_MONGO_CIDR>` with your MongoDB cluster CIDR (for example `10.20.0.0/24`). Allow TCP 443 egress to `199.36.153.2/31` for `restricted.firestore.goog` (or `136.124.0.0/23` if using the default `firestore.goog` domain), and include `199.36.153.4/30` (`restricted.googleapis.com`) or `199.36.153.8/30` (`private.googleapis.com`) if the VM also reaches `*.googleapis.com`:

```bash
# Default-deny egress for firesync-runner VMs
gcloud compute firewall-rules create firesync-deny-all-egress \
  --project="$PROJECT_ID" \
  --network="$NETWORK" \
  --direction=EGRESS \
  --priority=65534 \
  --action=DENY \
  --rules=all \
  --destination-ranges=0.0.0.0/0 \
  --target-tags=firesync-runner

# Allow TLS egress to Firestore MongoDB-compatible restricted VIP (199.36.153.2/31)
# and Google APIs restricted VIP (199.36.153.4/30). Replace 199.36.153.2/31 with
# 136.124.0.0/23 if using the default firestore.goog domain.
gcloud compute firewall-rules create firesync-allow-firestore-egress \
  --project="$PROJECT_ID" \
  --network="$NETWORK" \
  --direction=EGRESS \
  --priority=1000 \
  --action=ALLOW \
  --rules=tcp:443 \
  --destination-ranges=199.36.153.2/31,199.36.153.4/30 \
  --target-tags=firesync-runner

# Allow egress to source MongoDB (default port 27017)
gcloud compute firewall-rules create firesync-allow-mongo-egress \
  --project="$PROJECT_ID" \
  --network="$NETWORK" \
  --direction=EGRESS \
  --priority=1000 \
  --action=ALLOW \
  --rules=tcp:27017 \
  --destination-ranges=<SOURCE_MONGO_CIDR> \
  --target-tags=firesync-runner
```

## 4. Transport Security (TLS 1.2+) and Credentials

- **TLS 1.2+ minimum by default**: FireSync sets `tls.VersionTLS12` as the minimum TLS version on all MongoDB driver connections (including async index builders) and rejects plaintext URIs or `tlsInsecure=true` / `tlsAllowInvalidCertificates=true` / `tlsAllowInvalidHostnames=true` at startup.
- **Enable TLS on source URIs**: Include `?tls=true` (or use `mongodb+srv://`) on your source connection string. If your self-managed MongoDB uses a private or enterprise Certificate Authority, pass `&tlsCAFile=/path/to/ca.pem` in `source.connectionString` instead of disabling certificate verification.
- **Target Firestore authentication**:
  - Prefer **GCE VM service-account authentication** (`gcloud firestore databases connection-string --auth=gce-vm`) when running on a dedicated Compute Engine VM so no static password is written to disk.
  - When using **SCRAM-SHA-256**, lock down `mongodb_replication_config.json` permissions (`chmod 600 mongodb_replication_config.json`), preserve `tls=true&loadBalanced=true&retryWrites=false`, and delete temporary migration credentials after cutover.
- **Telemetry endpoint**: Leave `telemetry.httpAddr` disabled or bound strictly to loopback (`127.0.0.1:9090`), and inspect `/status` over an IAP SSH tunnel rather than exposing telemetry on a VPC or public interface.

## 5. Pre-Flight Network and TLS Verification

Verify private-only networking and TLS 1.2+ handshakes before running a migration:

```bash
# 1. Confirm the VM has no external IP (should return empty)
gcloud compute instances describe "$VM_NAME" \
  --project="$PROJECT_ID" \
  --zone="$ZONE" \
  --format='get(networkInterfaces[0].accessConfigs[0].natIP)'

# 2. On the VM (via --tunnel-through-iap), verify TLS 1.2+ to source MongoDB
openssl s_client -connect <SOURCE_MONGO_HOST>:27017 -tls1_2 </dev/null

# 3. Verify dry-run connectivity and transport validation with FireSync
./firesync -mode=backfill-only -dry-run
```
