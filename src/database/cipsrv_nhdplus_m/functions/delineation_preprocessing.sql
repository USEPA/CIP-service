DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.delineation_preprocessing';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_m.delineation_preprocessing(
    IN  p_aggregation_flag            BOOLEAN
   ,IN  p_srid                        INTEGER
   ,IN  p_return_delineation_geometry BOOLEAN
   ,IN  p_return_topology_results     BOOLEAN
   ,IN  p_extra_catchments            BIGINT[]
   ,OUT out_records_inserted          INTEGER
   ,OUT out_return_code               NUMERIC
   ,OUT out_status_message            VARCHAR
)
VOLATILE
AS $BODY$
DECLARE
   int_inserted INTEGER;
   str_sql      TEXT;
   
BEGIN
   
   out_return_code      := 0;
   out_records_inserted := 0;
   
   ----------------------------------------------------------------------------
   -- Step 10
   -- If no aggregation requested, then just load nad83 column
   ---------------------------------------------------------------------------- 
   IF NOT p_aggregation_flag
   THEN
      str_sql := '
         INSERT INTO tmp_catchments(
             nhdplusid
            ,areasqkm
            ,hydroseq
            ,shape
         )
         SELECT
          b.nhdplusid
         ,b.areasqkm
         ,a.hydroseq
         ,CASE WHEN $1 THEN public.ST_TRANSFORM(b.shape,4269) ELSE NULL::GEOMETRY END AS shape
         FROM
         tmp_navigation_results a
         JOIN
         cipsrv_nhdplus_m.nhdpluscatchment_' || p_srid::VARCHAR || ' b
         ON
         b.nhdplusid = a.nhdplusid
      ';
      
      EXECUTE str_sql
      USING p_return_delineation_geometry;
      
      GET DIAGNOSTICS int_inserted = ROW_COUNT;
      out_records_inserted := out_records_inserted + int_inserted;
      
      IF array_length(p_extra_catchments,1) > 0
      THEN
         str_sql := '
            INSERT INTO tmp_catchments(
                nhdplusid
               ,areasqkm
               ,hydroseq
               ,shape
            )
            SELECT
             a.nhdplusid
            ,a.areasqkm
            ,0
            ,CASE WHEN $1 THEN ST_Transform(a.shape,4269) ELSE NULL::GEOMETRY END AS shape
            FROM
            cipsrv_nhdplus_m.nhdpluscatchment_' || p_srid::VARCHAR || ' a
            WHERE
            a.nhdplusid = ANY($2)
            ON CONFLICT DO NOTHING
         ';

         EXECUTE str_sql
         USING
          p_return_delineation_geometry
         ,p_extra_catchments;
         
         GET DIAGNOSTICS int_inserted = ROW_COUNT;
         out_records_inserted := out_records_inserted + int_inserted;

      END IF;

   -----------------------------------------------------------------------------
   -- Step 20
   -- Load the temp table based on the grid locality value
   -----------------------------------------------------------------------------
   ELSE
      str_sql := '
         INSERT INTO tmp_catchments(
             nhdplusid
            ,areasqkm
            ,hydroseq
            ,shape_' || p_srid::VARCHAR || '
         )
         SELECT
          b.nhdplusid
         ,b.areasqkm
         ,a.hydroseq
         ,CASE WHEN NOT $1 THEN b.shape ELSE NULL::GEOMETRY END AS shape
         FROM
         tmp_navigation_results a
         JOIN
         cipsrv_nhdplus_m.nhdpluscatchment_' || p_srid::VARCHAR || ' b
         ON
         b.nhdplusid = a.nhdplusid
      ';

      EXECUTE str_sql
      USING p_return_topology_results;
      
      GET DIAGNOSTICS int_inserted = ROW_COUNT;
      out_records_inserted := out_records_inserted + int_inserted;
         
      IF array_length(p_extra_catchments,1) > 0
      THEN
         str_sql := '
            INSERT INTO tmp_catchments(
                nhdplusid
               ,areasqkm
               ,hydroseq
               ,shape_' || p_srid::VARCHAR || '
            )
            SELECT
             a.nhdplusid
            ,a.areasqkm
            ,0
            ,CASE WHEN NOT $1 THEN a.shape ELSE NULL::GEOMETRY END AS shape
            FROM
            cipsrv_nhdplus_m.nhdpluscatchment_' || p_srid::VARCHAR || ' a
            WHERE
            a.nhdplusid = ANY($2)
            ON CONFLICT DO NOTHING
         ';

         EXECUTE str_sql
         USING 
          p_return_topology_results
         ,p_extra_catchments;
         
         GET DIAGNOSTICS int_inserted = ROW_COUNT;
         out_records_inserted := out_records_inserted + int_inserted;

      END IF;  
   
   END IF;

   ----------------------------------------------------------------------------
   -- Step 30
   -- I guess that went okay
   ----------------------------------------------------------------------------
   IF out_records_inserted IS NULL
   OR out_records_inserted = 0
   THEN
      out_return_code    := -101;
      out_status_message := 'No Catchments match navigation results';
      RETURN;

   END IF;
   
END;
$BODY$ 
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.delineation_preprocessing';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s(%s) OWNER TO cipsrv',a,b);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s(%s) TO PUBLIC',a,b);
   ELSE
   IF a IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s OWNER TO cipsrv',a);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s TO PUBLIC',a);
   ELSE RAISE EXCEPTION 'prob'; 
   END IF;END IF;
END$$;

