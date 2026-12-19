DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.load_aggregated_catchment';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_h.load_aggregated_catchment(
    IN  p_grid_srid               INTEGER
   ,OUT out_return_code           INTEGER
   ,OUT out_status_message        VARCHAR
)
VOLATILE
AS $BODY$ 
DECLARE
   num_areasqkm    NUMERIC;
   sdo_output      public.GEOMETRY;
   str_sql         TEXT;
   
BEGIN

   str_sql := '
      SELECT 
      public.ST_UNION(shape_' || p_grid_srid::VARCHAR || ')
      FROM (
         SELECT
         aa.shape_' || p_grid_srid::VARCHAR || '
         FROM
         tmp_catchments aa
         ORDER BY 
         aa.hydroseq
      ) a   
   ';
   EXECUTE str_sql
   INTO sdo_output;
   
   IF sdo_output IS NULL
   THEN
      out_return_code    := -101;
      out_status_message := 'Catchment aggregation failed';
      RETURN;
      
   END IF;
   
   num_areasqkm := public.ST_AREA(sdo_output) * 0.000001;
   
   sdo_output := public.ST_TRANSFORM(sdo_output,4269);
   
   INSERT INTO tmp_catchments(
       nhdplusid
      ,sourcefc
      ,areasqkm
      ,shape
   ) VALUES (
       -9999999
      ,'AGGR'
      ,num_areasqkm
      ,sdo_output
   );
   
   out_return_code := 0;
   
   RETURN;   
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.load_aggregated_catchment';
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

