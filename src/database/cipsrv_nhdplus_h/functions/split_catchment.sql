DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.split_catchment';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_h.split_catchment(
    IN  p_split_point  public.GEOMETRY
   ,IN  p_nhdplusid    BIGINT   DEFAULT NULL
   ,IN  p_known_region VARCHAR  DEFAULT NULL
) RETURNS public.GEOMETRY
STABLE
AS $BODY$
DECLARE 
   rec               RECORD;
   int_nhdplusid     BIGINT       := p_nhdplusid;
   int_original_srid INTEGER;
   int_raster_srid   INTEGER;
   sdo_results       public.GEOMETRY;
   sdo_results2      public.GEOMETRY;
   sdo_point         public.GEOMETRY;
   sdo_catchment     public.GEOMETRY;
   sdo_catchmentsp   public.GEOMETRY;
   sdo_temp          public.GEOMETRY;
   sdo_temp2         public.GEOMETRY;
   sdo_top_point     public.GEOMETRY;
   sdo_downstream    public.GEOMETRY;
   sdo_grid_point    public.GEOMETRY;
   sdo_catch_buffer  public.GEOMETRY;
   int_depth         INTEGER := 1;
   rast              public.RASTER;
   rast_fac          public.RASTER;
   int_column_x      INTEGER;
   int_row_y         INTEGER;
   str_sql           TEXT;
   
BEGIN

   --------------------------------------------------------------------------
   -- Step 10
   -- Check over incoming parameters and set parameters
   --------------------------------------------------------------------------
   IF p_split_point IS NULL
   THEN
      RETURN NULL;
      
   END IF;    
   
   IF public.ST_GEOMETRYTYPE(p_split_point) <> 'ST_Point'
   THEN
      RAISE EXCEPTION 'split point geometry must be single point';

   END IF;

   --------------------------------------------------------------------------
   -- Step 20
   -- Determine the projection 
   --------------------------------------------------------------------------
   rec := cipsrv_nhdplus_h.determine_grid_srid(
       p_geometry       := p_split_point
      ,p_known_region   := p_known_region
   );
   int_raster_srid    := rec.out_srid;
   
   IF rec.out_return_code != 0
   THEN
      RAISE EXCEPTION '%: %',rec.out_return_code,rec.out_status_message;
      
   END IF;

   --------------------------------------------------------------------------
   -- Step 30
   -- Project initial point
   --------------------------------------------------------------------------
   int_original_srid := public.ST_SRID(p_split_point);

   IF int_original_srid <> int_raster_srid
   THEN
      sdo_point := public.ST_TRANSFORM(p_split_point,int_raster_srid);
      
   ELSE
      sdo_point := p_split_point;

   END IF;

   --------------------------------------------------------------------------
   -- Step 40
   -- Fetch the catchment outline to clip with
   --------------------------------------------------------------------------
   IF int_nhdplusid IS NOT NULL
   THEN
      str_sql := '
         SELECT
         a.shape
         FROM
         cipsrv_nhdplus_h.nhdpluscatchment_' || int_nhdplusid::VARCHAR || ' a
         WHERE
         a.nhdplusid = $1
      ';
      EXECUTE str_sql 
      INTO sdo_catchment
      USING int_nhdplusid;
       
   ELSE
      str_sql := '
         SELECT
          public.ST_SNAPTOGRID(a.shape,0.05)
         ,a.nhdplusid
         FROM
         cipsrv_nhdplus_h.nhdpluscatchment_' || int_nhdplusid::VARCHAR || ' a
         WHERE
         public.ST_INTERSECTS(a.shape,$1) LIMIT 1
      ';
      EXECUTE str_sql 
      INTO 
       sdo_catchment
      ,int_nhdplusid
      USING sdo_point;

   END IF;

   IF sdo_catchment IS NULL
   THEN
      RETURN NULL;

   END IF;
  
   --------------------------------------------------------------------------
   -- Step 50
   -- Buffer the catchment to get a slightly larger fdr raster 
   -- This size value may need tuning
   --------------------------------------------------------------------------
   sdo_catch_buffer := public.ST_BUFFER(
       sdo_catchment
      ,50
   );
   
   --------------------------------------------------------------------------
   -- Step 60
   -- Fetch the catchment rasters
   --------------------------------------------------------------------------
   rec := cipsrv_nhdplus_h.fetch_grids_by_geometry(
       p_FDR_input        := sdo_catch_buffer
      ,p_FAC_input        := sdo_catchment
      ,p_known_region     := int_raster_srid::VARCHAR
      ,p_FDR_nodata       := 255
      ,p_FAC_nodata       := 2147483647
      ,p_crop             := TRUE
   );
   rast     := rec.out_FDR;
   rast_fac := rec.out_FAC;
   
   IF rast IS NULL
   THEN
      RAISE EXCEPTION 'No results for FDR raster';
      
   ELSIF rast_fac IS NULL
   THEN
      RAISE EXCEPTION 'No results for FAC raster';
   
   END IF;
   --RAISE WARNING 'inc area %',public.ST_AREA(sdo_catchment);
   --RAISE WARNING 'fdr area % sum %',public.ST_AREA(public.ST_MINCONVEXHULL(rast)),public.ST_SUMMARY(rast);
   --RAISE WARNING 'fac area % sum %',public.ST_AREA(public.ST_MINCONVEXHULL(rast_fac)),public.ST_SUMMARY(rast_fac);

   --------------------------------------------------------------------------
   -- Step 70
   -- Determine what we think is the top of the flowline
   --------------------------------------------------------------------------
   sdo_top_point := cipsrv_nhdplus_h.top_of_flow(
       p_nhdplusid            := int_nhdplusid
      ,p_permanent_identifier := NULL
      ,p_reachcode            := NULL 
      ,p_known_region         := int_raster_srid::VARCHAR
      ,p_2d_flag              := TRUE
      ,p_polygon_mask         := ST_Buffer(sdo_catchment,-1)
   );
   --RAISE WARNING '%',public.ST_ASEWKT(public.ST_TRANSFORM(public.ST_COLLECT(sdo_top_point,sdo_catchment),4269));

   --------------------------------------------------------------------------
   -- Step 80
   -- Get the nearest cell on the flow grid
   --------------------------------------------------------------------------   
   rec := cipsrv_engine.deepest_cell(
       p_input               := sdo_top_point
      ,p_FDR                 := rast
      ,p_FAC                 := rast_fac 
   );
   int_column_x := rec.out_columnX;
   int_row_y    := rec.out_rowY;
   --RAISE WARNING '% %',int_column_x,int_row_y;
   --RAISE WARNING 'deepest cell %',public.ST_ASEWKT(public.ST_TRANSFORM(public.ST_PIXELASPOINT(rast,int_column_x,int_row_y),4269));

   --------------------------------------------------------------------------
   -- Step 90
   -- Generate the downstream path
   --------------------------------------------------------------------------
   sdo_downstream := cipsrv_engine.raster_raindrop(
       p_raster       := rast
      ,p_columnX      := int_column_x
      ,p_rowY         := int_row_y
   );
   --RAISE WARNING '%',public.ST_ASEWKT(public.ST_TRANSFORM(sdo_downstream,4269));

   --------------------------------------------------------------------------
   -- Step 100
   -- Convert downstream path into multipoint and get closest point to input
   --------------------------------------------------------------------------
   SELECT 
   ST_Collect(geom) 
   INTO 
   sdo_downstream
   FROM
   ST_DumpPoints(sdo_downstream);
   
   sdo_grid_point := public.ST_CLOSESTPOINT(
       sdo_downstream
      ,sdo_point
   );
   --RAISE WARNING '%',public.ST_ASEWKT(public.ST_TRANSFORM(sdo_catchment,4269));
   --RAISE WARNING '%',public.ST_ASEWKT(public.ST_TRANSFORM(sdo_grid_point,4269));
   
   --------------------------------------------------------------------------
   -- Step 110
   -- Use new grid point to split catchment
   --------------------------------------------------------------------------
   rec := public.ST_WORLDTORASTERCOORD(
       rast
      ,sdo_grid_point
   );
   IF rec IS NULL
   THEN
      RAISE EXCEPTION 'point not on raster error';
      
   END IF;
   
   int_column_x := rec.columnx;
   int_row_y    := rec.rowy;
   --RAISE WARNING '% %',int_column_x,int_row_y;
   --RAISE WARNING 'split point %',public.ST_ASEWKT(public.ST_TRANSFORM(public.ST_PIXELASPOINT(rast,int_column_x,int_row_y),4269));
   --RAISE WARNING '% %',public.ST_WIDTH(rast),public.ST_HEIGHT(rast);
   
   --------------------------------------------------------------------------
   -- Step 120
   -- Recursively delineation the upstream cells
   --------------------------------------------------------------------------
   rec := cipsrv_engine.fdr_upstream_norecursion(
       p_column_x := int_column_x
      ,p_row_y    := int_row_y
      ,iout_rast  := rast
   );
   --RAISE WARNING '%'  ,public.ST_ASEWKT(public.ST_TRANSFORM(public.ST_MINCONVEXHULL(rec.iout_rast),4269));
   --RAISE WARNING '% %',public.ST_WIDTH(rec.iout_rast),public.ST_HEIGHT(rec.iout_rast);
   
   --------------------------------------------------------------------------
   -- Step 130
   -- Blank out all but the delineated cells (make nodata 0 for ST_Polygon)
   --------------------------------------------------------------------------
   rast := public.ST_RECLASS(
       rec.iout_rast
      ,1
      ,'[0-98]:0,99:99,[100-255]:0'
      ,'8BUI'
      ,0
   );
   --RAISE WARNING 'reclassed % %',public.ST_AREA(public.ST_MINCONVEXHULL(rast)),public.ST_SUMMARY(rast);
   
   --------------------------------------------------------------------------
   -- Step 140
   -- Build a polygon from the remaining cells with value 99
   -- Clip the results down the original catchment size to remove padding
   --------------------------------------------------------------------------
   sdo_results := public.ST_POLYGON(
       public.ST_CLIP(
           rast
          ,sdo_catchment
          ,255
          ,TRUE
       )
      ,1
   );
   --RAISE WARNING '%',public.ST_AREA(sdo_catchment);
   --RAISE WARNING '% %',public.ST_AREA(sdo_results),public.ST_ASEWKT(public.ST_TRANSFORM(sdo_results,4269));
   
   --------------------------------------------------------------------------
   -- Step 150
   -- Reduce to single polygon if possible
   --------------------------------------------------------------------------
   IF public.ST_NUMGEOMETRIES(sdo_results) = 1
   THEN
      sdo_results := public.ST_GEOMETRYN(sdo_results,1);

   END IF;
   
   --------------------------------------------------------------------------
   -- Step 180
   -- Project to match input point
   --------------------------------------------------------------------------
   IF int_original_srid <> int_raster_srid
   THEN
      sdo_results := public.ST_TRANSFORM(
          sdo_results
         ,int_original_srid
      );
      
   END IF;

   --------------------------------------------------------------------------
   -- Step 190
   -- Return what we got
   --------------------------------------------------------------------------
   RETURN sdo_results;

END;
$BODY$ 
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.split_catchment';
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
