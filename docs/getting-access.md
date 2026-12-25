# Getting satchel its keys and access

What you need to set up before satchel can store sessions and rent GPUs: three services, one file of keys. At the end is a rough budget. Prices and menu names were checked on 2026-12-24.

| Service | Used for | Cost to set up |
|---|---|---|
| Cloudflare R2 | Stores your encrypted sessions | $0, if you stay under 10 GB |
| Tailscale | Connects your machines and sessions | Free on the Personal plan |
| Vast.ai | Rents the GPUs | $10 of prepaid credit to start |

**Don't paste keys into a chat with Claude.** Chats are saved to disk. Put them in the file from step 1, and Claude can use them from there without displaying them.

## 1. Create the keys file

On the home machine (the Linux/WSL server that will run satchel), open a terminal and run:

```bash
mkdir -p ~/.satchel && chmod 700 ~/.satchel
touch ~/.satchel/access.env && chmod 600 ~/.satchel/access.env
nano ~/.satchel/access.env
```

Paste this in, then fill in each value as you go. Save in nano with Ctrl+O, Enter, then Ctrl+X.

```bash
R2_ACCOUNT_ID=
R2_BUCKET=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
TS_LOGIN=
TS_OAUTH_CLIENT_ID=
TS_OAUTH_CLIENT_SECRET=
VAST_API_KEY=
```

This file never goes in the repo. satchel does not read it: [setup.md](setup.md#4-create-the-config) shows where each value goes in satchel's config.

## 2. Cloudflare R2

1. Sign in at [dash.cloudflare.com](https://dash.cloudflare.com), or create a free account.
2. Go to **Storage & databases → R2 → Overview** and complete the checkout to turn R2 on. It should say **$0 due today**, with 10 GB of storage, 1 million Class A and 10 million Class B operations included each month.
3. Select **Create bucket**. Give it a name such as `satchel-sessions`, leave the location on **Automatic**, choose the **Standard** storage class, and create it. The name goes in `R2_BUCKET`.
4. Back on the R2 **Overview** page, under **Account Details**, copy the account ID into `R2_ACCOUNT_ID`.
5. In the same place, select **Manage** next to **API Tokens**, then **Create Account API token**:
   - Permission: **Object Read & Write**
   - Buckets: **only** the bucket you just made
6. Copy the **Access Key ID** and **Secret Access Key** into the file. The secret is shown only once.

Limiting the token to one bucket matters: the rented GPU machine receives this key, and its owner could keep it. Use the bucket for nothing else, and [replace the key after every rental](setup.md#after-a-rental).

### Staying under the free 10 GB

Cloudflare has no setting that stops R2 at a limit, so there are two safeguards:

- **Satchel has a 9 GB cap for each bucket.** The free 10 GB are for your whole Cloudflare account, so with other buckets in it, satchel's or not, lower `limit_gb` until everything together fits. It keeps count of what the whole bucket holds. It keeps 5% of the cap back, so an upload that would pass 8.55 GB is refused before it is sent, and you are told. It warns you from about 6.8 GB, and `satchel ls` shows the current total. Only you can raise the limit, by editing satchel's config file.
- **Cloudflare emails you if any charge appears.** Set this up now: **Manage Account → Billing → Billable Usage → Create budget alert**. Enter the lowest amount it accepts and your email. This alert covers your whole Cloudflare account and doesn't stop usage, so treat it as a backup.

You can check the bucket yourself under its **Metrics** tab. If you did go over, the checkout page lists $0.015 per GB per month, so 1 GB over for a whole month is about 2 cents.

## 3. Tailscale

You need to be an Owner or Admin of your tailnet.

**A new tailnet lets every device reach every other.** With that rule a rented GPU machine could open connections to all your devices, so it has to go. The policy below denies by default and allows only what satchel needs.

1. Open the [Access controls](https://console.tailscale.com/admin/acls) page and **save a copy of the current policy** somewhere safe.
2. If you have never changed the policy, replace all of it with this. Put your own Tailscale login in place of `you@example.com`, in all three places:

   ```
   {
       // Who may create satchel's temporary devices.
       "tagOwners": {
           "tag:satchel-admin": ["autogroup:admin"],
           "tag:satchel":       ["tag:satchel-admin"],
           "tag:satchel-cli":   ["tag:satchel-admin"],
       },

       // Whatever no rule allows is denied.
       "acls": [
           // Everyone reaches their own devices.
           {"action": "accept", "src": ["autogroup:member"], "dst": ["autogroup:self:*"]},
           // You reach your sessions.
           {"action": "accept", "src": ["you@example.com"], "dst": ["tag:satchel:*"]},
           // satchel's own command reaches the control port of sessions.
           {"action": "accept", "src": ["tag:satchel-cli"], "dst": ["tag:satchel:7777"]},
           // No rule has tag:satchel as a source, so a session reaches nothing.
       ],

       // Tailscale refuses to save a policy that fails these.
       "tests": [
           {"src": "you@example.com", "accept": ["tag:satchel:22"]},
           {"src": "tag:satchel-cli", "accept": ["tag:satchel:7777"], "deny": ["tag:satchel:22"]},
           {"src": "tag:satchel", "deny": ["you@example.com:22", "tag:satchel:22", "tag:satchel:7777"]},
       ],
   }
   ```

   If you use several accounts for your sessions, add each to the second rule.

   **What else this changes:** other people in your tailnet no longer reach your devices, nor you theirs. Devices with other tags, subnet routes and exit nodes can't be used until you add a rule for them. An exit node, for example, needs `{"action": "accept", "src": ["autogroup:member"], "dst": ["autogroup:internet:*"]}`. The policy above also leaves out the `"ssh"` section, which only matters if you use Tailscale SSH; satchel doesn't.
3. If you already have a policy of your own, add the three tags, the last two rules and the tests to it instead. Then **remove every rule that has `*` as a source**, such as `"src": ["*"], "dst": ["*"]`, in `"acls"` and in `"grants"`, and replace it with rules for what you use. A rule with `*` as a source includes the rented machines.
4. Save. If a test fails, the editor says which, and nothing changes. The tests under `"tests"` are what shows that a rented machine is shut out: they run at every save. The **Preview rules** tab also shows how the rules apply: no destination should be open to `tag:satchel`. `tailscale ping` between two of your own devices doesn't show this, only that they still reach each other.
5. Open [Trust credentials](https://console.tailscale.com/admin/settings/trust-credentials), then choose **Credential → OAuth**. Give it **write** access to these two scopes and nothing else:
   - Auth keys (`auth_keys`), with the tag `tag:satchel-admin`
   - Devices, core (`devices:core`), with the same tag
6. Generate it, then copy the client ID and secret into the file. The secret is shown only once.
7. In `TS_LOGIN`, put the email of the Tailscale account signed in on the PC you'll work from. If you use two accounts, note both: later you give `satchel init` one `--login` for each (`--login you@example.com --login other@example.com`), not a list with commas. Only these accounts will be able to open your sessions.

**What this allows:**

| Who | Access to satchel sessions |
|---|---|
| The accounts in the second rule | Full; the session also checks its own list (`--login`) |
| Anyone else in your tailnet | None, because no rule grants it |
| A rented GPU machine | Can't open connections to any of your devices, because no rule lists `tag:satchel` as a source |

If a training run ever needs something on your home network, add a rule for that one address and port then.

## 4. Vast.ai

1. Create an account at [cloud.vast.ai](https://cloud.vast.ai).
2. Go to **Billing → Add Credit** and add **$10** (the minimum is $5).
3. On the Billing page, leave automatic billing off and turn on the low-balance email, set at about $2. Vast has no spending cap, so prepaid credit is your main limit.
4. Open [Keys](https://cloud.vast.ai/manage-keys/), then under **API Keys** select **+New**. Name it `satchel` and allow only:
   - `misc` (search for machines)
   - `instance_read`
   - `instance_write` (rent and shut down machines)
5. Copy the key into `VAST_API_KEY`. It is shown only once.

**Know this about billing:** a *stopped* machine still charges for storage. Only *destroying* it stops all charges. Satchel destroys machines after use, but check the [Instances](https://cloud.vast.ai/instances/) page after a test. If a card is saved, Vast can charge it when your balance goes below zero.

## 5. Finish

Go on with [setup.md](setup.md), which copies these values into satchel's config.

You don't need a Hugging Face account, because the example model should download without one. You'll sign in to Claude Code once, inside your first session.

**If a key ever leaks,** delete it on the same page where you made it, create a new one, and update the file.

## Rough budget

### Building and testing the first version: about $25, and allow up to $40

| Item | Assumption | Estimate |
|---|---|---|
| Test moves on an RTX 3090 | 25 hours at about $0.40 | $10 |
| Final tests on an RTX 4090 | 5 hours at about $0.95 | $5 |
| Data transfer on Vast.ai | about 375 GB at $0.012 and 100 GB at $0.05 | $9–10 |
| Cloudflare R2 | capped at 9 GB, inside the free 10 GB | $0 |
| Tailscale, Go, Docker images | free | $0 |
| **Total** | | **about $25** |

The hours and data sizes are guesses. The rates are real: they come from verified datacenter machines listed on Vast.ai on 2026-12-24, and they change daily. Start with $10 and top up as needed.

### Using it afterwards

| Use | Rate |
|---|---|
| RTX 3090 | $0.27–0.48 per hour |
| RTX 4090 | $0.71–1.37 per hour, including 100 GB of disk |
| Moving data on or off a rented machine | $0.01–0.05 per GB |
| R2 storage | $0 up to 10 GB; satchel's cap is 9 GB. Downloads are free |

Vast charges for traffic per GB, both ways: about $0.01 per GB in the middle, and up to $0.05. satchel prints the price before it rents.

For example, 10 hours a month on an RTX 4090 comes to roughly $7–14, plus data transfer.

### What could cost more than expected

- **A rented machine left running:** an RTX 4090 costs about $17–33 per day.
- **Filling the 9 GB:** the first version never deletes old snapshots, so storage only grows. When it's full, you either start a new bucket and delete the old one, or raise the limit and pay. The checkout page showed $0.015 per GB per month on 2026-12-24, and Cloudflare's pricing page lists a rise to $0.0185.
- **Tailscale limits:** the free plan lists 6 users and 1,000 minutes a month for temporary devices, which is how satchel sessions connect. Tailscale says it doesn't currently enforce the temporary-device limit, but that could change.
