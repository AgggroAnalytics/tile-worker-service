from pyproj import CRS
from shapely.geometry import Polygon, MultiPolygon, GeometryCollection

def get_utm_crs(lon: float, lat: float) -> CRS:
    zone = int((lon + 180) // 6) + 1
    epsg = 32600 + zone if lat >= 0 else 32700 + zone
    return CRS.from_epsg(epsg)


def normalize_polygonal(geom):
    if isinstance(geom, Polygon):
        return MultiPolygon([geom])
    if isinstance(geom, MultiPolygon):
        return geom
    raise ValueError(f"Expected Polygon or MultiPolygon, got {geom.geom_type}")


def extract_polygonal(geom):
    if geom.is_empty:
        return None

    if isinstance(geom, Polygon):
        return geom

    if isinstance(geom, MultiPolygon):
        return geom

    if isinstance(geom, GeometryCollection):
        polys = [g for g in geom.geoms if isinstance(g, (Polygon, MultiPolygon)) and not g.is_empty]
        if not polys:
            return None
        merged = []
        for g in polys:
            if isinstance(g, Polygon):
                merged.append(g)
            else:
                merged.extend(list(g.geoms))
        return MultiPolygon(merged) if len(merged) > 1 else merged[0]

    return None
