# CloudPulse — Multi-Cloud Monitoring & Auto-Failover Platform

CloudPulse is something I built to keep an eye on my own websites — it watches them across two different cloud providers, figures out when something's wrong using AI, tries to fix it automatically, and switches traffic to a backup cloud in real time if it has to. All without me needing to step in.

## Why I built this

I kept coming back to one question: what actually happens when a website's cloud provider goes down? For most small projects, nothing happens — the site just goes down with it, and you don't find out until someone complains. I wanted to build something that actually watches itself, understands *why* something's wrong, fixes what it can on its own, and fails over to a healthy cloud when it can't.

## How it's put together

- I built **3 websites** — NexaFlow, ShopNex, and PayNex — and hosted each one in **4 places**: AWS S3 in Mumbai and US-East, and Azure Blob Storage in Central India and US-East. That's 12 URLs I'm keeping track of.
- **4 Lambda probes** check every site every 5 minutes — latency, whether it's up, SSL validity, and whether the page content actually looks right.
- Getting AWS and Azure talking to each other was one of the harder parts. AWS can write straight into its own queue, but Azure can't — so Azure Functions send their results into Azure Service Bus, and a bridge Lambda on the AWS side constantly checks that queue and forwards everything into the same pipeline.
- Once everything's collected, an AI engine (`cloudpulse-aiops`) runs 5 checks per site — overall health, root cause (comparing my sites against something like Google, so I know if it's actually my problem or just a bad internet day), predictive failure detection based on latency trends, AWS vs Azure comparison, and a plain-English summary written by Amazon Bedrock.
- If something goes critical, a self-healing Lambda kicks in within 2 seconds — swaps in a "we'll be back soon" page automatically, and puts the real site back the moment it recovers.
- The part I'm proudest of: real-time failover through CloudFront. I put a single CloudFront distribution in front of all 3 sites, with AWS as the primary source and Azure as the backup. If AWS fails, CloudFront automatically retries the same request against Azure — in under 3 seconds, and the visitor never sees an error page.
- A separate Lambda checks in afterward to confirm which cloud actually served the request, by reading the response headers, and logs it — so I always have a record of what really happened, not just what was supposed to happen. If something doesn't match, it alerts me.
- I also built a router and a cost tracker that compare AWS vs Azure on speed and price — right now they just log recommendations, they don't act on them yet, which is the next thing I want to build.
- If anything goes into warning or critical, I get an email alert — capped so I'm not getting spammed every 5 minutes.
- Everything's visible through a web dashboard and mobile app I built — green means the main cloud is serving fine, orange means it switched to the backup, red means both are down.

## Tech I used

AWS Lambda, API Gateway, DynamoDB (with Streams), S3, SQS, SNS, EventBridge, CloudFront, Amazon Bedrock, Azure Functions, Azure Service Bus, Azure Blob Storage, Python 3.12

## How the repo is organized

cloudpulse/

├── lambdas/ # all the Lambda functions

├── dashboard/ # the web dashboard

├── mobile-pwa/ # the mobile app

└── screenshots/ # screenshots of it running


## How the failover actually works

1. Someone visits a site through CloudFront
2. CloudFront always tries AWS first
3. If AWS fails, CloudFront automatically retries the same request against Azure instead — under 3 seconds, no error shown
4. A separate Lambda checks the response afterward to confirm which cloud actually served it, and logs that to the database
5. If what it expected doesn't match what actually happened, it sends an alert

I built it this way on purpose — CloudFront handles the actual switching since it's fast and automatic, and my Lambda just double-checks and records what happened, instead of trying to control the switch itself. Early on I had both trying to control it at once, and they kept fighting each other — separating the two fixed it.

## Where things stand right now

Everything's currently switched off to avoid unnecessary cost, since this is a personal project. But the core of it — monitoring, AI analysis, self-healing, and the CloudFront failover — has all been tested end-to-end with real, simulated outages, and it genuinely works.

## What I'm working on next

- Redesigning the dashboard and mobile app to look cleaner and simpler
- Actually connecting the router and cost-tracker recommendations to real traffic-shifting, instead of just logging what they'd do
- Getting the Azure side fully flowing once that subscription is active
