-- Additional model variants served next to the active (f1) model, e.g. f2 = f1 features + weather + holidays.
-- The f1 dashboard keeps reading active_model; a variant dashboard (MODEL_VARIANT=f2) reads this table.
CREATE TABLE IF NOT EXISTS {schema}.model_variant (
  variant text PRIMARY KEY,
  model_version text NOT NULL,
  registry jsonb NOT NULL,
  activated_at_utc timestamptz NOT NULL DEFAULT now()
);
