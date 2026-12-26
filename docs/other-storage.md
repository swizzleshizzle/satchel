# Storage other than Cloudflare R2

satchel stores sessions in any service that speaks S3. R2 is the one it was built with. **Amazon S3 hasn't been tried with a real account yet.** The same tests pass against another S3 server that checks keys, signatures and regions.

Every replica of kind `s3` has a cap of 9 GB until you set another `limit_gb`, whoever runs the service.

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

## Other services

Use the endpoint and, if it has one, the region from the service's own instructions. Without `region`, satchel sends `auto`, which R2 wants. If a service refuses that, set `region`.
