DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.point_at_measure';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_h.point_at_measure(
    IN  p_nhdplusid               BIGINT
   ,IN  p_permanent_identifier    VARCHAR
   ,IN  p_reachcode               VARCHAR 
   ,IN  p_measure                 NUMERIC
   ,IN  p_2d_flag                 BOOLEAN DEFAULT TRUE
) RETURNS public.GEOMETRY
STABLE
AS
$BODY$ 
DECLARE
   sdo_output  public.GEOMETRY;
   boo_2d_flag BOOLEAN := p_2d_flag;
   
BEGIN

   ----------------------------------------------------------------------------
   -- Step 10
   -- Check over incoming parameters
   ----------------------------------------------------------------------------
   IF p_measure IS NULL
   OR p_measure < -1
   OR p_measure > 101
   THEN
      RAISE EXCEPTION 'measure cannot be null and must be between -1 and 101';
      
   END IF;
   
   IF boo_2d_flag IS NULL
   THEN
      boo_2d_flag := TRUE;
      
   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 20
   -- Grab the point if a normal measure
   ----------------------------------------------------------------------------
   IF p_measure >= 0 AND p_measure <= 100
   THEN
      IF p_nhdplusid IS NOT NULL
      THEN
         SELECT
         public.ST_GEOMETRYN(public.ST_LOCATEALONG(a.shape,p_measure,0),1) AS shape
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.nhdplusid = p_nhdplusid
         AND (
            p_measure = a.frommeas
            OR
            (a.frommeas < p_measure AND a.tomeas >= p_measure)
         );
      
      ELSIF p_permanent_identifier IS NOT NULL
      THEN
         SELECT
         public.ST_GEOMETRYN(public.ST_LOCATEALONG(a.shape,p_measure,0),1) AS shape
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.permanent_identifier = p_permanent_identifier
         AND (
            p_measure = a.frommeas
            OR
            (a.frommeas < p_measure AND a.tomeas >= p_measure)
         );
      
      ELSIF p_reachcode IS NOT NULL
      THEN
         SELECT
         public.ST_GEOMETRYN(public.ST_LOCATEALONG(a.shape,p_measure,0),1) AS shape
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.reachcode = p_reachcode
         AND (
            p_measure = a.frommeas
            OR
            (a.frommeas < p_measure AND a.tomeas >= p_measure)
         );
         
      ELSE
         RAISE EXCEPTION 'nhdplusid, permanent_identifier or reachcode required';
         
      END IF;
      
   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 30
   -- Grab the start point if measure = 101
   ----------------------------------------------------------------------------
   IF p_measure = 101
   THEN
      IF p_nhdplusid IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,1)
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.nhdplusid = p_nhdplusid;
      
      ELSIF p_permanent_identifier IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,1)
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.permanent_identifier = p_permanent_identifier;
      
      ELSIF p_reachcode IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,1)
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
             a.reachcode = p_reachcode
         AND a.tomeas = 100;
         
      ELSE
         RAISE EXCEPTION 'nhdplusid, permanent_identifier or reachcode required';
         
      END IF;
      
   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 40
   -- Grab the end point if measure = -1
   ----------------------------------------------------------------------------
   IF p_measure = -1
   THEN
      IF p_nhdplusid IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,public.ST_NPOINTS(a.shape))
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.nhdplusid = p_nhdplusid;
      
      ELSIF p_permanent_identifier IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,public.ST_NPOINTS(a.shape))
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
         a.permanent_identifier = p_permanent_identifier;
      
      ELSIF p_reachcode IS NOT NULL
      THEN
         SELECT
         public.ST_POINTN(a.shape,public.ST_NPOINTS(a.shape))
         INTO
         sdo_output
         FROM
         cipsrv_nhdplus_h.networknhdflowline a
         WHERE
             a.reachcode = p_reachcode
         AND a.frommeas = 0;
         
      ELSE
         RAISE EXCEPTION 'nhdplusid, permanent_identifier or reachcode required';
         
      END IF;
      
   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 50
   -- Return what we got
   ----------------------------------------------------------------------------
   IF boo_2d_flag
   THEN
      RETURN public.ST_FORCE2D(sdo_output);
      
   ELSE
      RETURN sdo_output;
   
   END IF;
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_h.point_at_measure';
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

