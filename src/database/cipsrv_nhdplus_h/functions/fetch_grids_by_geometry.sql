DO $$DECLARE
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.fetch_grids_by_geometry';
   IF b IS NOT NULL THEN
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_h.fetch_grids_by_geometry(
    IN  p_FDR_input                 public.GEOMETRY
   ,IN  p_FAC_input                 public.GEOMETRY
   ,IN  p_known_region              VARCHAR DEFAULT NULL
   ,IN  p_FDR_nodata                NUMERIC DEFAULT NULL
   ,IN  p_FAC_nodata                NUMERIC DEFAULT NULL
   ,IN  p_crop                      BOOLEAN DEFAULT TRUE
   ,OUT out_FDR                     public.RASTER
   ,OUT out_FAC                     public.RASTER
   ,OUT out_return_code             INTEGER
   ,OUT out_status_message          VARCHAR
)
STABLE
AS
$BODY$
DECLARE
   rec                RECORD;
   int_raster_srid    INTEGER;
   int_original_srid  INTEGER;
   sdo_test_input     public.GEOMETRY;
   sdo_fdr_selector   public.GEOMETRY := p_FDR_input;
   sdo_fac_selector   public.GEOMETRY := p_FAC_input;
   int_fdr_nodata     INTEGER  := p_FDR_nodata;
   int_fac_nodata     INTEGER  := p_FAC_nodata;
   str_sql            TEXT;
  
BEGIN

   out_FDR            := NULL;
   out_FAC            := NULL;
   out_return_code    := 0;
   out_status_message := NULL;

   ----------------------------------------------------------------------------
   -- Step 10
   -- Check over incoming parameters
   ----------------------------------------------------------------------------
   IF  sdo_fdr_selector IS NULL
   AND sdo_fac_selector IS NULL
   THEN
      RAISE EXCEPTION 'input selections cannot both be null';
     
   ELSIF sdo_fdr_selector IS NULL
   THEN
      sdo_test_input := sdo_fac_selector;
     
   ELSE
      sdo_test_input := sdo_fdr_selector;
  
   END IF;
  
   IF  sdo_fdr_selector IS NOT NULL
   AND public.ST_GEOMETRYTYPE(sdo_fdr_selector) NOT IN ('ST_Polygon','ST_MultiPolygon')
   THEN
      RAISE EXCEPTION 'fdr geometry selector must be polygon';
     
   END IF;
  
   IF  sdo_fac_selector IS NOT NULL
   AND public.ST_GEOMETRYTYPE(sdo_fac_selector) NOT IN ('ST_Polygon','ST_MultiPolygon')
   THEN
      RAISE EXCEPTION 'fac geometry selector must be polygon';
     
   END IF;
  
   IF int_fdr_nodata IS NULL
   THEN
      int_fdr_nodata := 255;
     
   END IF;
  
   IF int_fac_nodata IS NULL
   THEN
      int_fac_nodata := 2147483647;
     
   END IF;
  
   IF int_fdr_nodata < 0
   THEN
      RAISE EXCEPTION 'fdr nodata value must be unsigned 8 bit integer';
  
   END IF;  
  
   --------------------------------------------------------------------------
   -- Step 20
   -- Determine the grid projection
   --------------------------------------------------------------------------
   rec := cipsrv_nhdplus_h.determine_grid_srid(
       p_geometry       := sdo_fdr_selector
      ,p_known_region   := p_known_region
   );
   int_raster_srid    := rec.out_srid;
   out_return_code    := rec.out_return_code;
   out_status_message := rec.out_status_message;
  
   IF out_return_code != 0
   THEN
      RETURN;
     
   END IF;
  
   --------------------------------------------------------------------------
   -- Step 30
   -- Project initial point
   --------------------------------------------------------------------------
   int_original_srid := public.ST_SRID(sdo_test_input);

   IF  int_original_srid <> int_raster_srid
   THEN
      IF sdo_fdr_selector IS NOT NULL
      THEN
         sdo_fdr_selector := public.ST_TRANSFORM(sdo_fdr_selector,int_raster_srid);
     
      END IF;
     
      IF sdo_fac_selector IS NOT NULL
      THEN
         sdo_fac_selector := public.ST_TRANSFORM(sdo_fac_selector,int_raster_srid);
     
      END IF;
     
   END IF;

   --------------------------------------------------------------------------
   -- Step 40
   -- Fetch the FDR raster if requested
   --------------------------------------------------------------------------
   IF sdo_fdr_selector IS NOT NULL
   THEN
      str_sql := '
         SELECT
         public.ST_CLIP(
             public.ST_UNION(a.rast)
            ,$1
            ,$2
            ,$3
         )
         FROM
         cipsrv_nhdplusgrid_h.fdr_' || int_raster_srid::VARCHAR || '_rdt a
         WHERE
         public.ST_INTERSECTS(a.rast,$4)      
      ';
      EXECUTE str_sql 
      INTO out_FDR
      USING
       sdo_fdr_selector
      ,p_FDR_nodata
      ,p_crop
      ,sdo_fdr_selector;
  
   END IF;
   --RAISE WARNING 'fdr % % % %',int_raster_srid,public.ST_SRID(out_FDR),public.ST_SUMMARYSTATS(out_FDR),public.ST_ASEWKT(public.ST_MINCONVEXHULL(out_FDR));
   
   --------------------------------------------------------------------------
   -- Step 50
   -- Fetch the FAC raster if requested
   --------------------------------------------------------------------------
   IF sdo_fac_selector IS NOT NULL
   THEN
      str_sql := '
         SELECT
         public.ST_CLIP(
             public.ST_UNION(a.rast)
            ,$1
            ,$2
            ,$3
         )
         FROM
         cipsrv_nhdplusgrid_h.fac_' || int_raster_srid::VARCHAR || '_rdt a
         WHERE
         public.ST_INTERSECTS(a.rast,$4);
      ';
      EXECUTE str_sql 
      INTO out_FAC
      USING
       sdo_fac_selector
      ,p_FAC_nodata
      ,p_crop
      ,sdo_fac_selector;
  
   END IF;
   --RAISE WARNING 'fac % % % %',int_raster_srid,public.ST_SRID(out_FAC),public.ST_SUMMARYSTATS(out_FAC),public.ST_ASEWKT(public.ST_MINCONVEXHULL(out_FAC));
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.fetch_grids_by_geometry';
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
