DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.fdr_flowaccumulation';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_h.fdr_flowaccumulation(
    p_area_of_interest        IN  public.GEOMETRY
   ,p_default_weight          IN  INTEGER DEFAULT 1
   ,p_known_region            IN  VARCHAR DEFAULT NULL
   ,p_debug                   IN  BOOLEAN DEFAULT FALSE
   ,p_debug_identifier        IN  VARCHAR DEFAULT NULL
   ,out_flow_accumulation     OUT public.RASTER
   ,out_max_accumulation      OUT INTEGER
   ,out_max_accumulation_x    OUT INTEGER
   ,out_max_accumulation_y    OUT INTEGER
   ,out_max_accumulation_pt   OUT public.GEOMETRY
   ,out_raster_srid           OUT INTEGER
   ,out_cell_size_m           OUT NUMERIC
   ,out_return_code           OUT INTEGER
   ,out_status_message        OUT VARCHAR
)
STABLE
AS
$BODY$
DECLARE
   rec                 RECORD;
   int_depth_charge    INTEGER := 100000;
   int_cell_buffer     INTEGER := 5;
   int_default_weight  INTEGER := p_default_weight;
   int_columns         INTEGER;
   int_rows            INTEGER;
   rast_fdr            public.RASTER;
   int_depth           INTEGER;
   int_nidp_value      INTEGER;
   int_fdr_value       INTEGER;
   int_accu_value      INTEGER;
   int_flow_count      INTEGER;
   int_running_total   INTEGER;
   boo_continue        BOOLEAN;
   int_working_x       INTEGER;
   int_working_y       INTEGER;
   int_index           INTEGER;
   mat_fdr             INTEGER[][];
   mat_nidp            INTEGER[][];
   mat_accum           INTEGER[][];
   sdo_aoi             public.GEOMETRY;

BEGIN

   -- Zhou, G., Dong, W., and Wei, H.
   -- A fast and simple algorithm for calculating flow accumulation matrices 
   -- from raster digital elevation models
   -- Abstr. Int. Cartogr. Assoc., 
   
   out_return_code := 0;

   ----------------------------------------------------------------------------
   -- Step 10
   -- Check over incoming parameters
   ----------------------------------------------------------------------------
   out_max_accumulation := 0;

   IF p_area_of_interest IS NULL
   THEN
      RAISE EXCEPTION 'Input area of interest is null';

   END IF;

   IF int_default_weight IS NULL
   OR int_default_weight = 0
   THEN
      int_default_weight := 1;

   END IF;

   --------------------------------------------------------------------------
   -- Step 20
   -- Determine the grid projection
   --------------------------------------------------------------------------
   rec := cipsrv_nhdplus_h.determine_grid_srid(
       p_geometry     := p_area_of_interest
      ,p_known_region := p_known_region
   );
   out_raster_srid    := rec.out_srid;
   out_cell_size_m    := rec.out_grid_size;
   
   IF rec.out_return_code <> 0
   THEN
      RAISE EXCEPTION '%: %', rec.out_return_code,rec.out_status_message;

   END IF;

   ----------------------------------------------------------------------------
   -- Step 30
   -- Pull the FDR grid for the provided AOI
   ----------------------------------------------------------------------------
   IF public.ST_SRID(p_area_of_interest) = out_raster_srid
   THEN
      sdo_aoi := p_area_of_interest;
      
   ELSE
      sdo_aoi := public.ST_TRANSFORM(p_area_of_interest,out_raster_srid);
      
   END IF;
   
   IF p_debug
   THEN
      RAISE WARNING 'debug id %',p_debug_identifier;
      
   END IF;
   
   rec := cipsrv_nhdplus_h.fetch_grids_by_geometry(
       p_FDR_input       := sdo_aoi
      ,p_FAC_input       := NULL
      ,p_known_region    := out_raster_srid::VARCHAR
      ,p_FDR_nodata      := 255
      ,p_FAC_nodata      := NULL
      ,p_crop            := TRUE
   );
   rast_fdr := rec.out_FDR;

   IF rast_fdr IS NULL
   THEN
      RAISE WARNING 'area of interest does not intersect grid %',out_raster_srid;
      out_return_code := -1;
      out_status_message := 'area of interest does not intersect grid ' || out_raster_srid::VARCHAR;
      RETURN;
   
   END IF;

   ----------------------------------------------------------------------------
   -- Step 40
   -- Create the nidp and results rasters
   ----------------------------------------------------------------------------
   int_columns := public.ST_WIDTH(rast_fdr);
   int_rows    := public.ST_HEIGHT(rast_fdr);
   
   IF p_debug
   THEN
      RAISE WARNING 'initial raster is % cols by % rows for % bytes',int_columns,int_rows,PG_COLUMN_SIZE(rast_fdr);
   
   END IF;
   
   IF int_columns IS NULL
   OR int_rows    IS NULL
   THEN
      out_return_code    := -11;
      out_status_message := 'area of interest does not intersect fdr grid';
      RETURN;
   
   END IF;

   out_flow_accumulation := public.ST_MAKEEMPTYRASTER(
      rast := rast_fdr
   );
   
   IF p_debug
   THEN
      RAISE WARNING 'raw out flow accum raster is % cols by % rows for % bytes',public.ST_WIDTH(out_flow_accumulation),public.ST_HEIGHT(out_flow_accumulation),PG_COLUMN_SIZE(out_flow_accumulation);
   
   END IF;

   out_flow_accumulation := public.ST_AddBand(
       rast         := out_flow_accumulation
      ,index        := 1
      ,pixeltype    := '32BSI'::TEXT
      ,initialvalue := -2
      ,nodataval    := -1
   );
   
   IF p_debug
   THEN
      RAISE WARNING 'seeded out flow accum raster is % cols by % rows for % bytes',public.ST_WIDTH(out_flow_accumulation),public.ST_HEIGHT(out_flow_accumulation),PG_COLUMN_SIZE(out_flow_accumulation);
   
   END IF;

   ----------------------------------------------------------------------------
   -- Step 50
   -- Generate the nidp raster set and carve original nodata into output raster
   ----------------------------------------------------------------------------
   mat_fdr  := public.ST_DUMPVALUES(
       rast    := rast_fdr
      ,nband   := 1
      ,exclude_nodata_value := FALSE
   );

   mat_nidp := public.ST_DUMPVALUES(
       rast    := out_flow_accumulation
      ,nband   := 1
      ,exclude_nodata_value := FALSE
   );

   mat_accum := public.ST_DUMPVALUES(
       rast    := out_flow_accumulation
      ,nband   := 1
      ,exclude_nodata_value := FALSE
   );

   IF p_debug
   THEN
      RAISE WARNING 'initial mat_accum array is % cols by % rows for % bytes',ARRAY_LENGTH(mat_accum,2),ARRAY_LENGTH(mat_accum,1),PG_COLUMN_SIZE(mat_accum);
   
   END IF;

   FOR i IN 1 .. int_columns
   LOOP
      FOR j IN 1 .. int_rows
      LOOP
         int_flow_count := 0;
         
         IF mat_fdr[j][i] = 255
         THEN
            int_flow_count := -1;
            
         ELSE
            -- [1,1]
            IF j > 1 AND i > 1
            THEN
               IF mat_fdr[j-1][i-1] = 2
               THEN
                  int_flow_count := int_flow_count + 1;

               END IF;
               
            END IF;
            
            -- [1,2]
            IF j > 1
            THEN
               IF mat_fdr[j-1][i] = 4
               THEN
                  int_flow_count := int_flow_count + 1;

               END IF;
               
            END IF;
            
            -- [1,3]
            IF j > 1 AND i < int_columns
            THEN
               IF mat_fdr[j-1][i+1] = 8
               THEN
                  int_flow_count := int_flow_count + 1;
                 
               END IF;
               
            END IF;

            -- [2,1]
            IF i > 1
            THEN
               IF mat_fdr[j][i-1] = 1
               THEN
                  int_flow_count := int_flow_count + 1;

               END IF;
               
            END IF;
            
            -- [2,3]
            IF i < int_columns
            THEN
               IF mat_fdr[j][i+1] = 16
               THEN
                  int_flow_count := int_flow_count + 1;

               END IF;
               
            END IF;
            
            -- [3,1]
            IF j < int_rows AND i > 1
            THEN
               IF mat_fdr[j+1][i-1] = 128
               THEN
                  int_flow_count := int_flow_count + 1;
                  
               END IF;
               
            END IF;

            -- [3,2]
            IF j < int_rows
            THEN
               IF mat_fdr[j+1][i] = 64
               THEN
                  int_flow_count := int_flow_count + 1;

               END IF;
               
            END IF;
            
            -- [3,3]
            IF j < int_rows AND i < int_columns
            THEN
               IF mat_fdr[j+1][i+1] = 32
               THEN
                  int_flow_count := int_flow_count + 1;
                  
               END IF;
               
            END IF;
            
         END IF;
         
         mat_nidp[j][i] := int_flow_count;

         IF int_flow_count = -1
         THEN
            mat_accum[j][i] := -1;

         ELSE
            mat_accum[j][i] := 1;

         END IF;

      END LOOP;

   END LOOP;

   ----------------------------------------------------------------------------
   -- Step 60
   -- Search for source cells and run downstream to first intersection cell
   ----------------------------------------------------------------------------
   FOR i IN 1 .. int_columns
   LOOP
      FOR j IN 1 .. int_rows
      LOOP
         int_nidp_value := mat_nidp[j][i];

         --....................................................................
         IF int_nidp_value = 0
         THEN
            --raise warning 'source found at %, %',i,j;
            int_running_total := 0;
            int_working_x := i;
            int_working_y := j;

            int_depth := 1;
            boo_continue := TRUE;

            <<outer_loop>>
            WHILE boo_continue
            LOOP
               int_depth := int_depth + 1;
               IF int_depth > int_depth_charge
               THEN
                  RAISE EXCEPTION 'depth charge';

               END IF;

               --++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
               int_fdr_value := mat_fdr[int_working_y][int_working_x];
               int_accu_value := mat_accum[int_working_y][int_working_x];

               --++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
               int_running_total := int_running_total + int_accu_value;
               mat_accum[int_working_y][int_working_x] := int_running_total;
               
               IF int_running_total > out_max_accumulation
               THEN
                  out_max_accumulation     := int_running_total;
                  out_max_accumulation_x   := int_working_x;
                  out_max_accumulation_y   := int_working_y;
                  
               END IF;

               --++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
               int_nidp_value := mat_nidp[int_working_y][int_working_x];

               IF int_nidp_value > 1
               THEN
                  mat_nidp[int_working_y][int_working_x] := int_nidp_value - 1;

               END IF;

               --++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
               CASE int_fdr_value
               WHEN 1
               THEN
                  int_working_x := int_working_x + 1;
                  int_working_y := int_working_y;

               WHEN 2
               THEN
                  int_working_x := int_working_x + 1;
                  int_working_y := int_working_y + 1;

               WHEN 4
               THEN
                  int_working_x := int_working_x;
                  int_working_y := int_working_y + 1;

               WHEN 8
               THEN
                  int_working_x := int_working_x - 1;
                  int_working_y := int_working_y + 1;

               WHEN 16
               THEN
                  int_working_x := int_working_x - 1;
                  int_working_y := int_working_y;
   
               WHEN 32
               THEN
                  int_working_x := int_working_x - 1;
                  int_working_y := int_working_y - 1;

               WHEN 64
               THEN
                  int_working_x := int_working_x;
                  int_working_y := int_working_y - 1;

               WHEN 128
               THEN
                  int_working_x := int_working_x + 1;
                  int_working_y := int_working_y - 1;

               WHEN 0
               THEN
                  -- end of the line sink
                  boo_continue := FALSE;

               ELSE
                  --RAISE WARNING 'exiting grid for % at %, %',int_fdr_value,int_working_x,int_working_y;
                  boo_continue := FALSE;

               END CASE;

               --++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
               IF int_nidp_value > 1
               OR mat_fdr[int_working_y][int_working_x] = 255
               THEN
                  --RAISE WARNING 'intersection found at %, %',int_working_x,int_working_y;
                  boo_continue := FALSE;

               ELSIF int_working_x < 1 OR int_working_x > int_columns
               OR    int_working_y < 1 OR int_working_y > int_rows
               THEN
                  --RAISE WARNING 'exiting grid at %, %',int_working_x,int_working_y;
                  boo_continue := FALSE;
               
               END IF;

            END LOOP;

         END IF;

      END LOOP;

   END LOOP;
   
   mat_fdr  := NULL;
   mat_nidp := NULL;

   ----------------------------------------------------------------------------
   -- Step 60
   -- Return the matrix as raster
   ----------------------------------------------------------------------------
   IF p_debug
   THEN
      RAISE WARNING 'pass 1 size % cols by % rows for % bytes',ARRAY_LENGTH((mat_accum)[:][1:2000],2),ARRAY_LENGTH((mat_accum)[:][1:2000],1),PG_COLUMN_SIZE((mat_accum)[:][1:2000]);
         
   END IF;
   
   out_flow_accumulation := public.ST_SETVALUES(
       rast    := out_flow_accumulation
      ,nband   := 1
      ,x       := 1
      ,y       := 1
      ,newvalueset := (mat_accum)[:][1:2000]
   );
   
   IF ARRAY_LENGTH(mat_accum,2) > 2000
   THEN
   
      IF p_debug
      THEN
         RAISE WARNING 'pass 2 size % cols by % rows for % bytes',ARRAY_LENGTH((mat_accum)[:][2001:4000],2),ARRAY_LENGTH((mat_accum)[:][2001:4000],1),PG_COLUMN_SIZE((mat_accum)[:][2001:4000]);
            
      END IF;
      
      out_flow_accumulation := public.ST_SETVALUES(
          rast    := out_flow_accumulation
         ,nband   := 1
         ,x       := 2001
         ,y       := 1
         ,newvalueset := (mat_accum)[:][2001:4000]
      );
   
   END IF;
   
   IF ARRAY_LENGTH(mat_accum,2) > 4000
   THEN
   
      IF p_debug
      THEN
         RAISE WARNING 'pass 3 size % cols by % rows for % bytes',ARRAY_LENGTH((mat_accum)[:][4001:6000],2),ARRAY_LENGTH((mat_accum)[:][4001:6000],1),PG_COLUMN_SIZE((mat_accum)[:][4001:6000]);
            
      END IF;
      
      out_flow_accumulation := public.ST_SETVALUES(
          rast    := out_flow_accumulation
         ,nband   := 1
         ,x       := 4001
         ,y       := 1
         ,newvalueset := (mat_accum)[:][4001:6000]
      );
   
   END IF;
   
   IF ARRAY_LENGTH(mat_accum,2) > 6000
   THEN
   
      IF p_debug
      THEN
         RAISE WARNING 'pass 4 size % cols by % rows for % bytes',ARRAY_LENGTH((mat_accum)[:][6001:8000],2),ARRAY_LENGTH((mat_accum)[:][6001:8000],1),PG_COLUMN_SIZE((mat_accum)[:][6001:8000]);
            
      END IF;
      
      out_flow_accumulation := public.ST_SETVALUES(
          rast    := out_flow_accumulation
         ,nband   := 1
         ,x       := 6001
         ,y       := 1
         ,newvalueset := (mat_accum)[:][6001:8000]
      );
   
   END IF;
   
   IF ARRAY_LENGTH(mat_accum,2) > 8000
   THEN
   
      IF p_debug
      THEN
         RAISE WARNING 'pass 5 size % cols by % rows for % bytes',ARRAY_LENGTH((mat_accum)[:][8001:],2),ARRAY_LENGTH((mat_accum)[:][8001:],1),PG_COLUMN_SIZE((mat_accum)[:][8001:]);
            
      END IF;
      
      out_flow_accumulation := public.ST_SETVALUES(
          rast    := out_flow_accumulation
         ,nband   := 1
         ,x       := 8001
         ,y       := 1
         ,newvalueset := (mat_accum)[:][8001:]
      );
   
   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 70
   -- Return pourpoint as geometry
   ----------------------------------------------------------------------------
   out_max_accumulation_pt := public.ST_PIXELASCENTROID(
       rast   := out_flow_accumulation
      ,x      := out_max_accumulation_x
      ,y      := out_max_accumulation_y
   );
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.fdr_flowaccumulation';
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

