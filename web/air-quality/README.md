# Air Quality by County: web app

The serving layer of the project is a publicly accessible web application that reads from the four `harshinij_aq_*` HBase tables populated by the batch layer (Hive) and the speed layer (Spark Streaming). The application is deployed using the CloudFormation stack `student-harshinij-air-quality` and is available at [https://d31seoxh32a0ao.cloudfront.net](https://d31seoxh32a0ao.cloudfront.net).

```
browser → CloudFront (HTTPS, WAF rate limit)
            ├─ /*                 → S3: the React page
            └─ GET  /api/tables/… → API Gateway → Lambda (in the EMR VPC) → HBase REST (private)
```

The HBase REST server remains private and is accessible only through the Lambda function. The function can read only the four allowlisted tables, retrieving one row or one page of prefix scan results at a time. The web application is read-only and does not require users to log in. Requests that bypass CloudFront are rejected with an HTTP 403 status code.

## Layout
 
| Path | What it is |
|---|---|
| `api/core/` | HBase REST client and table allowlist (`hbase.js`), request handlers (`handlers.js`), tests |
| `api/lambda/` | The Lambda handler (`tableRows.js`) and the CloudFront origin check (`http.js`) |
| `api/dev-server/` | Local development only: Express server and a mock HBase |
| `client/` | The React page: `src/airquality/AirQualityApp.jsx` |
| `infra/` | CloudFormation template (`template.yaml`) and deploy scripts |

## Tables read
 
| Table | Row key | Used for |
|---|---|---|
| `harshinij_aq_counties` | `17031` (state + county code) | State and county lists |
| `harshinij_aq_county_month` | `17031202306` (county + year + month) | Average AQI by year, days by category by month |
| `harshinij_aq_county_hour` | `17031PM2507` (county + pollutant + hour) | Time of day averages |
| `harshinij_aq_latest` | `170313103PM25` (site + pollutant) | Right now |
 
Each row key begins with the county code, allowing the web application to retrieve county-specific data using a single prefix scan per table. The tables store totals and counts, and the web application calculates the averages from these values.

## Test and deploy
 
```bash
cd api && npm install && npm test          # 17 tests
cd ..
 
HBASE_REST_URL=http://ip-172-31-28-224.us-east-2.compute.internal:8070 infra/deploy.sh air-quality   # API and stack
infra/deploy-site.sh air-quality           # the page
```
 
The `HBASE_REST_URL` environment variable points the Lambda function to the current cluster's HBase REST server, since the shared class configuration still referenced the old cluster. If the cluster changes, the new hostname can be obtained by running `hostname -f` on its primary node. Run `deploy.sh` after making changes to `api/` or `infra/`, and `deploy-site.sh` after making changes to `client/`.

## Check it
 
```bash
curl https://d31seoxh32a0ao.cloudfront.net/api/tables/harshinij_aq_counties/rows?prefix=17031
# {"rows":[{"key":"17031","columns":{"info:county_name":"Cook","info:state_name":"Illinois"}}],"next":null}
 
curl https://d31seoxh32a0ao.cloudfront.net/api/tables/harshinij_aq_county_month/rows/17031202306
# Cook County, June 2023: "aqi:aqi_total":3261, "aqi:days":30 (average AQI 109, wildfire smoke)
```

A table not on the allowlist returns `404 Unknown table`.

## **Troubleshooting**

- `502`**&#x20;"Temporarily unavailable":** The Lambda function cannot connect to the HBase REST server. Verify that the hostname in `HBASE_REST_URL` matches the output of `hostname -f` on the cluster. Check that the REST server is running using `curl -s http://localhost:8070/version`. View the Lambda logs using `aws logs tail /aws/lambda/<TableRowsFunctionName>`.
- `404 Unknown table`**:** The requested table is not in the allowlist. Add the table to `TABLES` in `api/core/hbase.js` and redeploy the API using `deploy.sh`.