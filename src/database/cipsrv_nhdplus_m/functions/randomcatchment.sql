DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.randomcatchment';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_m.randomcatchment(
    IN  p_region                VARCHAR DEFAULT NULL
   ,IN  p_include_extended      BOOLEAN DEFAULT FALSE
   ,IN  p_return_geometry       BOOLEAN DEFAULT FALSE
   ,IN  p_known_nhdplusid       BIGINT  DEFAULT NULL
   ,OUT out_nhdplusid           BIGINT
   ,OUT out_areasqkm            NUMERIC
   ,OUT out_catchmentstatecodes VARCHAR[]
   ,OUT out_shape               public.GEOMETRY
   ,OUT out_centroid            public.GEOMETRY
   ,OUT out_return_code         INTEGER
   ,OUT out_status_message      VARCHAR
)
STABLE
AS $BODY$
DECLARE
   boo_search           BOOLEAN;
   int_sanity           INTEGER;
   num_samp             NUMERIC;
   str_statecode        VARCHAR;
   boo_include_extended BOOLEAN := p_include_extended;
   boo_return_geometry  BOOLEAN := p_return_geometry;
   str_sql              VARCHAR;
   int_srid             INTEGER;
   
BEGIN

   --------------------------------------------------------------------------
   -- Step 10
   -- Check over incoming parameters
   --------------------------------------------------------------------------
   out_return_code := 0;
   
   IF boo_include_extended IS NULL
   THEN
      boo_include_extended := FALSE;
      
   END IF;
   
   IF boo_return_geometry IS NULL
   THEN
      boo_return_geometry := FALSE;
      
   END IF;
   
   --------------------------------------------------------------------------
   -- Step 20
   -- Select a random navigable flowline
   --------------------------------------------------------------------------
   boo_search := TRUE;
   int_sanity := 0;
   
   IF p_known_nhdplusid IS NOT NULL
   THEN
      out_nhdplusid := p_known_nhdplusid;
   
   ELSE
      WHILE boo_search
      LOOP
         int_srid := NULL;
         num_samp := 0.001;
         
         IF p_region IN ('CONUS','5070')
         THEN
            int_srid := 5070;
         
         ELSIF p_region IN ('ALASKA','AK','3338')
         THEN
            int_srid := 3338;
            num_samp := 0.01;
            
         ELSIF p_region IN ('HAWAII','HI','26904')
         THEN
            int_srid := 26904;
            num_samp := 0.1;
            
         ELSIF p_region IN ('PRVI','32161')
         THEN
            int_srid := 32161;
            num_samp := 0.1;
            
         ELSIF p_region IN ('GUAMMAR','GUMP','32655')
         THEN
            int_srid := 32655;
            num_samp := 0.1;
            
         ELSIF p_region IN ('AMSAMOA','AS','32702')
         THEN
            int_srid := 32702;
            num_samp := 0.1;
            
         END IF;
            
         IF int_srid IS NOT NULL
         THEN         
            str_sql := FORMAT('
               SELECT
               a.nhdplusid
               FROM (
                  SELECT
                   aa.nhdplusid
                  FROM
                  cipsrv_nhdplus_m.nhdpluscatchment_' || int_srid::VARCHAR || ' aa
                  TABLESAMPLE SYSTEM(%L)
               ) a
               ORDER BY RANDOM()
               LIMIT 1
            ',num_samp);
                  
         ELSE
            str_sql := FORMAT('
               SELECT
               a.nhdplusid
               FROM (
                  SELECT
                   aa.nhdplusid
                  FROM
                  cipsrv_nhdplus_m.nhdpluscatchment aa
                  TABLESAMPLE SYSTEM(%L)
               ) a
               ORDER BY RANDOM()
               LIMIT 1
            ',num_samp);
         
         END IF;
         
         EXECUTE str_sql
         INTO
         out_nhdplusid;
         
         IF out_nhdplusid IS NOT NULL
         THEN
            boo_search := FALSE;
            
         END IF;
         
         int_sanity := int_sanity + 1;
         IF int_sanity > 10
         THEN
            num_samp := num_samp * 2;
            
         END IF;
         
         IF int_sanity > 25
         THEN
            out_return_code := -9;
            out_status_message := 'Unable to sample ' || COALESCE(p_region,'') || ' via ' || num_samp::VARCHAR;
            
            RETURN;
            
         END IF;
         
      END LOOP;
      
   END IF;
   
   --------------------------------------------------------------------------
   -- Step 30
   -- Get the catchment details
   --------------------------------------------------------------------------
   SELECT
    a.areasqkm
   ,CASE WHEN boo_return_geometry THEN a.shape ELSE NULL::public.GEOMETRY END AS shape
   ,CASE WHEN boo_return_geometry THEN public.ST_POINTONSURFACE(a.shape) ELSE NULL::public.GEOMETRY END AS shape_centroid
   INTO
    out_areasqkm
   ,out_shape
   ,out_centroid
   FROM
   cipsrv_nhdplus_m.nhdpluscatchment a
   WHERE
   a.nhdplusid = out_nhdplusid;

END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.randomcatchment';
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

