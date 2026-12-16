-- Feature flag test data for dab_feature_flags_aapflag table.
--
-- AWX migrations may already have created these rows. Reuse a matching row,
-- but fail if its value would change the collector's expected test data.
DO $$
DECLARE
  flag RECORD;
BEGIN
  FOR flag IN
    SELECT *
    FROM (VALUES
      (
        'FEATURE_INDIRECT_NODE_COUNTING_ENABLED',
        'Indirect Node Counting',
        'boolean',
        'True',
        false,
        'supported',
        true,
        'boolean',
        'Enables indirect node counting for managed hosts.'
      ),
      (
        'FEATURE_SOME_DISABLED_FLAG',
        'Some Disabled Feature',
        'boolean',
        'False',
        false,
        'supported',
        true,
        'boolean',
        'A feature that is currently disabled.'
      ),
      (
        'FEATURE_ANALYTICS_ENABLED',
        'Analytics',
        'boolean',
        'True',
        false,
        'tech-preview',
        true,
        'boolean',
        'Enables analytics data collection.'
      )
    ) AS expected(
      name, ui_name, condition, value, required, support_level,
      visibility, toggle_type, description
    )
  LOOP
    IF EXISTS (
      SELECT 1
      FROM public.dab_feature_flags_aapflag
      WHERE name = flag.name
        AND condition = flag.condition
        AND value IS DISTINCT FROM flag.value
    ) THEN
      RAISE EXCEPTION 'Existing feature flag % has an unexpected value', flag.name;
    END IF;

    IF NOT EXISTS (
      SELECT 1
      FROM public.dab_feature_flags_aapflag
      WHERE name = flag.name
        AND condition = flag.condition
    ) THEN
      INSERT INTO public.dab_feature_flags_aapflag (
          modified, created, name, ui_name, condition, value, required,
          support_level, visibility, toggle_type, description, support_url,
          labels, created_by_id, modified_by_id
      ) VALUES (
          '2025-11-04 15:00:00+00', '2025-11-04 15:00:00+00',
          flag.name, flag.ui_name, flag.condition, flag.value, flag.required,
          flag.support_level, flag.visibility, flag.toggle_type, flag.description,
          '', NULL, NULL, NULL
      );
    END IF;
  END LOOP;
END $$;
