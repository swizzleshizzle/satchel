# Storage other than Cloudflare R2

satchel stores sessions in any service that speaks S3, and in Azure Blob Storage. R2 is the one it was built with. **Amazon S3 and Azure haven't been tried with a real account yet.** The same tests pass against another S3 server that checks keys, signatures and regions, and against Azurite, Microsoft's emulator of Azure.

Every replica of kind `s3` or `azure-blob` has a cap of 9 GB until you set another `limit_gb`, whoever runs the service.

## Amazon S3

1. Create a bucket just for satchel, in a region near you. Keep public access blocked, and leave **versioning off**: old versions are billed, and satchel's cap doesn't count them.
2. Create an IAM user for satchel without console access, and give it only this policy, with your bucket's name in both places:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": ["s3:ListBucket", "s3:ListBucketMultipartUploads"],
         "Resource": "arn:aws:s3:::my-satchel"
       },
       {
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:ListMultipartUploadParts"],
         "Resource": "arn:aws:s3:::my-satchel/*"
       }
     ]
   }
   ```

   This key can't delete anything, because satchel never deletes. It can still overwrite. A rented machine gets this key, so replace it after every rental: create a second access key for the same user, do steps 2 and 3 of [After a rental](setup.md#after-a-rental), then delete the old key, once no other session is on a rented machine.
3. Create an access key for that user, and add the replica to `~/.satchel/config.toml`:

   ```toml
   [[replicas]]
   name = 'cloud'
   kind = 's3'
   endpoint = 's3.eu-west-1.amazonaws.com'
   bucket = 'my-satchel'
   access_key = '...'
   secret_key = '...'
   ```

   `endpoint` names the bucket's region and leaves the bucket out. satchel takes the region from it. You can also set `region` yourself, but it has to be the same one. If satchel says that it doesn't know the region, use a bucket in another one.
4. Set a budget alert at Amazon.

**What it costs:** Amazon bills for storage, for requests, and for data that leaves it. These download: every move to a rented machine (the session and the satchel program), every move home (the work done there), and every `satchel check` (the whole latest snapshot, each time). Look at [Amazon's prices](https://aws.amazon.com/s3/pricing/) for your region first. R2 doesn't charge for downloads.

## Azure Blob Storage

1. Create a storage account **just for satchel**: its key opens everything in the account. Take a standard account (general-purpose v2) without a hierarchical namespace, and don't allow anonymous access.
2. On the account's data protection page, turn off **soft delete for blobs** and **versioning**. The Azure portal turns soft delete on for new accounts. Azure then keeps, and bills, a copy of all that is overwritten. satchel counts these copies towards its cap.
3. Create a container in it, with private access.
4. Under "Access keys", copy one of the two keys, and add the replica to `~/.satchel/config.toml`:

   ```toml
   [[replicas]]
   name = 'cloud'
   kind = 'azure-blob'
   account = 'mysatchel'
   container = 'satchel'
   account_key = '...'
   ```

   For Azure in China or for the US government, add `endpoint`, such as `'https://mysatchel.blob.core.usgovcloudapi.net'`.
5. Set a budget alert at Azure.

**The key stays with the `satchel` command on your home machine.** A session, at home or on a rented machine, gets a token that home signs with the key. It can read, write and list in this one container. It can't delete, but it can overwrite, and lock an object or move it to the archive tier, which you would have to undo in the Azure portal. It is valid for 24 hours, and satchel sends a new one whenever it has a session save or restore.

**After a rental** there is no key to replace, but the machine's last token stays valid until its 24 hours are over. If you don't trust the host, end it at once: put the account's second key into the config, then regenerate the first one at Azure. That also ends the token of a session on another rented machine, until satchel sends it a new one.

If your organization doesn't allow access with account keys, satchel can't use its Azure storage yet. If it limits how long shared access signatures may be valid, that has to be 25 hours or more.

**What it costs:** Azure bills for storage, for requests, and for data that leaves it. See above for what satchel downloads.

## Other services

Use the endpoint and, if it has one, the region from the service's own instructions. Without `region`, satchel sends `auto`, which R2 wants. If a service refuses that, set `region`. A rented machine gets the key of such a service itself, so [replace it after every rental](setup.md#after-a-rental).
