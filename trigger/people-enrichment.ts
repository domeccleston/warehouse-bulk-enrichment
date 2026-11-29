import { task } from "@trigger.dev/sdk/v3";
import {
  runPeopleEnrichment,
  type PeopleEnrichmentPayload,
} from "../src/pipelines/people-enrichment";

export const peopleEnrichmentTask = task({
  id: "people-enrichment",
  maxDuration: 3600,
  queue: { concurrencyLimit: 1 },
  run: async (payload?: PeopleEnrichmentPayload) => runPeopleEnrichment(payload),
});
