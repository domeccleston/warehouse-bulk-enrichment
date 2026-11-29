import { task } from "@trigger.dev/sdk/v3";
import {
  runCompanyEnrichment,
  type CompanyEnrichmentPayload,
} from "../src/pipelines/company-enrichment";

export const companyEnrichmentTask = task({
  id: "company-enrichment",
  maxDuration: 3600,
  queue: { concurrencyLimit: 1 },
  run: async (payload?: CompanyEnrichmentPayload) => runCompanyEnrichment(payload),
});
