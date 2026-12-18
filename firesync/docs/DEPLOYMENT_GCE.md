# Deploying FireSync on Compute Engine

This page sets up a Compute Engine VM for FireSync. It creates the VM, gives it access to Firestore, and builds FireSync on it. At the end, continue with the [User Guide](USER_GUIDE.md) to configure and run the migration.

## Before you begin

You need:

- A Google Cloud project with a [Firestore with MongoDB compatibility database](https://cloud.google.com/firestore/mongodb-compatibility/docs/create-databases).
- The [gcloud CLI](https://cloud.google.com/sdk/docs/install) on your workstation, signed in to an account that can create service accounts, grant roles, and create VMs in the project.
- A source MongoDB that the VM can connect to.

Run steps 1 to 5 on your workstation, in one shell. Set these variables first; the commands use them:

```bash
export PROJECT_ID=<PROJECT_ID>
export DATABASE_ID=<FIRESTORE_DATABASE_ID>
export ZONE=us-central1-a
export VM_NAME=firesync-vm
export SA_EMAIL=firesync-vm@$PROJECT_ID.iam.gserviceaccount.com
```

Choose a zone close to the Firestore database and the source.

## 1. Create a service account for the VM

FireSync logs in to Firestore as the VM's service account. Create one:

```bash
gcloud iam service-accounts create firesync-vm \
  --project=$PROJECT_ID \
  --display-name="FireSync VM"
```

Then give it read and write access to Firestore data. A new service account takes a few seconds to become usable: if this command says that the service account does not exist, wait and run it again.

```bash
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" \
  --role=roles/datastore.user \
  --condition=None
```

The role covers every Firestore database in the project. To limit it to one database, see [Configure per-database access permissions](https://cloud.google.com/firestore/mongodb-compatibility/docs/create-databases#configure_per-database_access_permissions).

## 2. Create the VM

> [!TIP]
> For production migrations requiring private-only networking (no external IP, Private Google Access, VPC Peering/Private Service Connect, IAP SSH, and TLS 1.2+ firewall rules), follow the [VPC Networking and Transport Security Guide](NETWORKING_SECURITY.md).

```bash
gcloud compute instances create $VM_NAME \
  --project=$PROJECT_ID \
  --zone=$ZONE \
  --machine-type=n2-highmem-64 \
  --image-family=ubuntu-2404-lts-amd64 \
  --image-project=ubuntu-os-cloud \
  --boot-disk-size=500GB \
  --boot-disk-type=pd-ssd \
  --network-interface=nic-type=GVNIC \
  --network-performance-configs=total-egress-bandwidth-tier=TIER_1 \
  --service-account=$SA_EMAIL \
  --scopes=cloud-platform
```

| Setting | Value |
|---|---|
| Machine type | `n2-highmem-64` (64 vCPUs, 512 GB memory), recommended to handle the parallelism of CDC |
| OS image | Ubuntu 24.04 LTS |
| Boot disk | 500 GB SSD persistent disk |
| Networking | Tier 1 egress bandwidth, with the gVNIC network interface |

<details>
<summary>The same VM in Terraform</summary>

```hcl
resource "google_compute_instance" "firesync" {
  project      = "<PROJECT_ID>"
  zone         = "us-central1-a"
  name         = "firesync-vm"
  machine_type = "n2-highmem-64"

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 500
      type  = "pd-ssd"
    }
  }

  network_interface {
    network  = "default"
    nic_type = "GVNIC"
    access_config {}
  }

  # Tier 1 egress bandwidth
  network_performance_config {
    total_egress_bandwidth_tier = "TIER_1"
  }

  service_account {
    email  = "firesync-vm@<PROJECT_ID>.iam.gserviceaccount.com"
    scopes = ["cloud-platform"]
  }
}
```

</details>

## 3. Let the VM reach the source and Firestore

- **Source MongoDB:** the VM connects out to the source, on port `27017` unless yours differs. If the source has an IP allowlist, as MongoDB Atlas does, add the VM's external IP address to it:

  ```bash
  gcloud compute instances describe $VM_NAME \
    --project=$PROJECT_ID \
    --zone=$ZONE \
    --format='get(networkInterfaces[0].accessConfigs[0].natIP)'
  ```

- **Firestore:** nothing to set up. The VM connects out to Firestore on port `443`.

## 4. Get the Firestore connection string

```bash
gcloud firestore databases connection-string \
  --database=$DATABASE_ID \
  --project=$PROJECT_ID \
  --auth=gce-vm
```

This prints the connection string for a VM that logs in with its service account. It contains no password. Keep it for step 7.

To log in with a username and password instead, see [Connect with username and password](https://cloud.google.com/firestore/mongodb-compatibility/docs/connect#scram). The connection string then contains the password.

## 5. Connect to the VM

```bash
gcloud compute ssh $VM_NAME \
  --project=$PROJECT_ID \
  --zone=$ZONE
```

This connects over SSH to the VM's external IP address. If your network does not allow SSH from the internet, add `--tunnel-through-iap` to connect through Identity-Aware Proxy instead. [Using IAP for TCP forwarding](https://cloud.google.com/iap/docs/using-tcp-forwarding) lists the firewall rule and the permissions that it needs.

Run the remaining steps on the VM.

## 6. Install Go and build FireSync

FireSync needs Go 1.26 or later. The `golang-go` package of Ubuntu 24.04 is older, so install Go from [go.dev](https://go.dev/doc/install):

```bash
sudo apt-get update && sudo apt-get install -y curl tmux

GO_VERSION=1.27.4
curl -LO https://go.dev/dl/go$GO_VERSION.linux-amd64.tar.gz
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go$GO_VERSION.linux-amd64.tar.gz
echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.profile
source ~/.profile
go version
```

Then download, verify, extract, and build the pinned FireSync source release (check the [Releases](https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases) page for newer `firesync/*` versions):

```bash
export FIRESYNC_VERSION="v0.1.0"
curl -fsSLO "https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases/download/firesync%2F${FIRESYNC_VERSION}/firesync-${FIRESYNC_VERSION}-src.tar.gz"
curl -fsSLO "https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases/download/firesync%2F${FIRESYNC_VERSION}/firesync-${FIRESYNC_VERSION}-SHA256SUMS.txt"
sha256sum --ignore-missing -c "firesync-${FIRESYNC_VERSION}-SHA256SUMS.txt" && \
  tar -xzf "firesync-${FIRESYNC_VERSION}-src.tar.gz"
cd "firesync-${FIRESYNC_VERSION}/firesync"
go build -o firesync ./cmd/firesync
```

## 7. Configure and run FireSync

1. Put your settings in `mongodb_replication_config.json`, in the `~/firesync-${FIRESYNC_VERSION}/firesync` directory. Use the connection string from step 4 as the target's `connectionString`. The [README](../README.md#configuration) has a minimal file, and the [User Guide](USER_GUIDE.md#production-configuration-template) has the production template.

2. Start a `tmux` session, so that FireSync keeps running if your SSH connection drops:

   ```bash
   tmux new -s firesync
   ```

3. In that session, check the setup with a dry run. With `-log-file`, FireSync also writes its log to a file:

   ```bash
   ./firesync -mode=backfill-only -dry-run -log-file=firesync.log
   ```

4. Continue with the [User Guide](USER_GUIDE.md): the pre-flight tests, then the migration runbook.

To leave the session running, press `Ctrl+B`, then `D`. After you reconnect to the VM, return to it with `tmux attach -t firesync`.

## 8. State files

FireSync keeps its state files (resume tokens, backfill checkpoints, the dead letter queue, the advisory lock, and the default telemetry status file) inside `.firesync/` in the directory it runs in, on the VM's boot disk (configurable via `stateDir` in `mongodb_replication_config.json`). Keep the VM until after cutover: deleting it deletes the boot disk, and the state files and logs with it. The [Architecture](ARCHITECTURE.md#state-files) page lists the files.

## 9. Clean up

After cutover, on your workstation:

```bash
gcloud compute instances delete $VM_NAME \
  --project=$PROJECT_ID \
  --zone=$ZONE

gcloud projects remove-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA_EMAIL" \
  --role=roles/datastore.user \
  --condition=None

gcloud iam service-accounts delete $SA_EMAIL \
  --project=$PROJECT_ID
```
