from pathlib import Path
import logging
import sys

import pandas as pd

# ======================================================
# CONFIG: base_path + logger 
# ======================================================

def setup_logger(base_path: Path) -> logging.Logger:
    log_file = base_path / "log_master.txt"

    logger = logging.getLogger("MASTER_ETL")
    logger.setLevel(logging.INFO)
    logger.propagate = False  # evita propagación a root logger

    if not logger.handlers:
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setFormatter(formatter)
        logger.addHandler(fh)

        # Solo mostrar en consola cuando NO estás en Airflow
        # (Airflow ya captura stdout/logs y si agregamos StreamHandler se duplica)
        import os
        if os.environ.get("AIRFLOW_HOME") is None:
            sh = logging.StreamHandler(sys.stdout)
            sh.setFormatter(formatter)
            logger.addHandler(sh)

    return logger


# ======================================================
# TASK 1: EXTRACT
# (lectura de PDFs y creacion el Excel base)
# ======================================================
def extract_master(base_path: Path, logger: logging.Logger) -> Path:
    

    import pdfplumber
    import re
    import pandas as pd

    logger.info("=== INICIO PROCESO MASTER ===")
    logger.info("Procesando PDFs de MASTER")

    PDF_FOLDER = base_path / "LIQUIDACIONES_MASTER"
    START_MARKER = "DESGLOSE DE DESCUENTOS"
    END_MARKER = "SR. COMERCIANTE"

    def leer_texto_completo(pdf_path: Path) -> str:
        texto_paginas = []
        with pdfplumber.open(pdf_path) as pdf:
            for page in pdf.pages:
                page_text = page.extract_text()
                if page_text:
                    texto_paginas.append(page_text)
        return "\n".join(texto_paginas)

    def extraer_bloque_desglose(texto: str,
                                start_marker: str = START_MARKER,
                                end_marker: str = END_MARKER) -> str:
        texto_upper = texto.upper()
        start_upper = start_marker.upper()
        end_upper = end_marker.upper()

        start_idx = texto_upper.find(start_upper)
        if start_idx == -1:
            return ""

        end_idx = texto_upper.find(end_upper, start_idx)

        if end_idx == -1:
            bloque = texto[start_idx:]
        else:
            bloque = texto[start_idx:end_idx]

        return bloque.strip()

    def extraer_establecimiento(texto: str) -> str:
        candidatos = re.findall(r"\b(\d{10})\b", texto)
        if not candidatos:
            return ""
        bruto = candidatos[0]
        limpio = bruto.lstrip("0")
        if limpio == "":
            limpio = "0"
        return limpio

    def convertir_bloque_a_columnas(bloque: str):
        filas = []
        lineas = bloque.split("\n")

        for linea in lineas:
            linea = linea.strip()
            if not linea:
                continue

            if "$" in linea:
                partes = linea.split("$", 1)
                descripcion = partes[0].strip()
                importe = partes[1].strip()
            else:
                descripcion = linea
                importe = ""

            filas.append((descripcion, importe))

        return filas

    def construir_filas_tabla(establecimiento: str, bloque: str):
        filas_desglose = convertir_bloque_a_columnas(bloque)
        filas_tabla = []

        for descripcion, importe in filas_desglose:
            filas_tabla.append((establecimiento, descripcion, importe))

        return filas_tabla

   
    if not PDF_FOLDER.exists():
        raise FileNotFoundError(f"⚠ No se encontró la carpeta: {PDF_FOLDER}")

    print(f"📂 Procesando carpeta: {PDF_FOLDER}\n")
    filas_totales = []

        
    archivos = list(PDF_FOLDER.glob("*.pdf"))
    logger.info(f"📄 PDFs encontrados en {PDF_FOLDER}: {len(archivos)}")
    print(f"📄 PDFs encontrados en {PDF_FOLDER}: {len(archivos)}")


    if not archivos:
        logger.warning("⚠ No se encontraron archivos PDF en la carpeta.")
        raise FileNotFoundError("No hay PDFs para procesar")

    procesados_ok = 0
    saltados = 0


    for pdf_path in archivos:
        logger.info(f"➡ Procesando: {pdf_path.name}")

        texto_completo = leer_texto_completo(pdf_path)

        establecimiento = extraer_establecimiento(texto_completo)
        if not establecimiento:
            logger.warning(f"⚠ {pdf_path.name}: no se encontró establecimiento. Se salta.")
            saltados += 1
            continue

        
        bloque_desglose = extraer_bloque_desglose(texto_completo)
        if not bloque_desglose:
            logger.warning(f"⚠ {pdf_path.name}: no se encontró bloque DESGLOSE. Se salta.")
            saltados += 1
            continue
        


        filas_tabla = construir_filas_tabla(establecimiento, bloque_desglose)
        filas_totales.extend(filas_tabla)

        procesados_ok += 1

        print(f"   ✅ Filas agregadas: {len(filas_tabla)}\n")

    if not filas_totales:
        raise ValueError("⚠ No se generaron filas. No se creará el Excel.")
        
    print(
        f"📌 Resumen PDFs -> OK: {procesados_ok} | "
        f"Saltados: {saltados} | "
        f"Total: {len(archivos)}"
    )




    logger.info(f"✅ Total de filas acumuladas: {len(filas_totales)}")

    columnas = ["establecimiento", "descripcion", "importe"]
    df_final = pd.DataFrame(filas_totales, columns=columnas)

    salida_excel = base_path / "desglose_descuentos_MASTER.xlsx"
    df_final.to_excel(salida_excel, index=False)

    
    print(f"✅ Excel FINAL generado en: {salida_excel}")
    logger.info("Excel desglose_descuentos_MASTER.xlsx generado")

    return salida_excel


# ======================================================
# TASK 2: TRANSFORM
# (acá va TODO lo que modifica/crea hojas: BASE_NUMERICA,
#  BASE_NUMERICA_CON_LOCALES, COSTOS)
# ======================================================
def transform_master(base_path: Path, archivo: Path, logger: logging.Logger) -> Path:
    """
    Recibe el Excel base y lo enriquece con hojas transformadas.
    Devuelve la misma ruta del archivo (modificado).
    """
    import pandas as pd

    # BASE_NUMERICA
    df = pd.read_excel(archivo)

    df["importe"] = (
        df["importe"]
        .astype(str)
        .str.replace(".", "", regex=False)
        .str.replace(",", ".", regex=False)
    )
    df["importe"] = pd.to_numeric(df["importe"], errors="coerce")

    with pd.ExcelWriter(
        archivo,
        engine="openpyxl",
        mode="a",
        if_sheet_exists="replace"
    ) as writer:
        df.to_excel(writer, sheet_name="BASE_NUMERICA", index=False)

    print("✅ Hoja BASE_NUMERICA creada correctamente (importes limpios)")
    logger.info("Hoja BASE_NUMERICA creada correctamente")

    # BASE_NUMERICA_CON_LOCALES
    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA")
    df_base["establecimiento"] = df_base["establecimiento"].astype(str)

    ruta_locales = base_path / "locales.xlsx"
    df_locales = pd.read_excel(ruta_locales, sheet_name="locales", dtype={0: str})
    df_locales = df_locales.iloc[:, :2]
    df_locales.columns = ["establecimiento", "nombre_local"]
    df_locales["establecimiento"] = df_locales["establecimiento"].astype(str)

    df_base = df_base.merge(df_locales, on="establecimiento", how="left")

    with pd.ExcelWriter(
        archivo,
        engine="openpyxl",
        mode="a",
        if_sheet_exists="replace"
    ) as writer:
        df_base.to_excel(writer, sheet_name="BASE_NUMERICA_CON_LOCALES", index=False)

    print("✅ Hoja BASE_NUMERICA_CON_LOCALES creada correctamente")
    logger.info("Hoja BASE_NUMERICA_CON_LOCALES creada correctamente")

    # ===============================
    # COSTOS con costos comerciales
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.contains("arancel|aran", case=False, na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "costos comerciales",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con costos comerciales por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con costos comerciales por local")

    # ===============================
    # costos financieros
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    dentro_de_rango = False
    indices_a_sumar = []

    for idx, row in df_base.iterrows():
        texto = str(row["descripcion"]).strip().lower()

        if "servicio costos financieros" in texto:
            dentro_de_rango = True
            continue

        if any(x in texto for x in ["dto.por ventas campaña", "payway", "base imponible"]):
            dentro_de_rango = False
            continue

        if dentro_de_rango:
            indices_a_sumar.append(idx)

    df_filtrado = df_base.loc[indices_a_sumar].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "costos financieros",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con costos financieros por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con costos financieros por local")

    # ===============================
    # Gastos promo
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    dentro_de_rango = False
    indices_a_sumar = []

    for idx, row in df_base.iterrows():
        texto = str(row["descripcion"]).strip().lower()

        if "dto.por ventas campaña" in texto:
            dentro_de_rango = True
            continue

        if "base imponible" in texto:
            dentro_de_rango = False
            continue

        if (not dentro_de_rango) and any(x in texto for x in ["cargo por servicio", "cargo serv", "cargo por serv"]):
            indices_a_sumar.append(idx)
            continue

        if dentro_de_rango:
            indices_a_sumar.append(idx)

    df_filtrado = df_base.loc[indices_a_sumar].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "gastos promo",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con gastos promo por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con gastos promo por local")

    # ===============================
    # Percepción IVA (AFIP - DGI)
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.contains("afip - dgi", case=False, na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "Percepción IVA RG 2408",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con Percepción IVA por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con Percepción IVA por local")

    # ===============================
    # IVA (iva 21 / iva 10)
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.lower().str.contains("iva 21|iva 10", na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "IVA CRÉD FISCAL TARJETAS DE CRÉDITO",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con IVA por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con IVA por local")

    # ===============================
    # IIBB TUCUMAN
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.contains("ib tucuman", case=False, na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "Retención IIBB Soportada - TUCUMAN",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con IIBB Tucumán por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con IIBB Tucumán por local")

    # ===============================
    # IIBB CABA
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.contains("ib cap.fed", case=False, na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "Retención IIBB Soportada - CABA",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con IIBB CABA por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con IIBB CABA por local")

    # ===============================
    # SIRTAC
    # ===============================

    df = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")
    df = df.reset_index(drop=True)

    resultados = []

    for local, df_local in df.groupby("nombre_local"):

        suma = 0
        establecimientos = set()
        df_local = df_local.reset_index(drop=True)

        for i in range(len(df_local)):
            texto = str(df_local.loc[i, "descripcion"]).lower()
            importe_actual = df_local.loc[i, "importe"]

            if "sirtac" in texto:
                if pd.notna(importe_actual):
                    suma += float(importe_actual)

                establecimientos.add(str(df_local.loc[i, "establecimiento"]))

                for j in range(i + 1, len(df_local)):
                    importe_sig = df_local.loc[j, "importe"]
                    if pd.notna(importe_sig):
                        suma += float(importe_sig)
                        establecimientos.add(str(df_local.loc[j, "establecimiento"]))
                        break

        if suma != 0:
            resultados.append({
                "LOCAL": local,
                "DESCRIPCION": "SIRTAC - Sistema retención tarjetas de Crédito",
                "IMPORTE": suma,
                "ESTABLECIMIENTO/S": ",".join(sorted(establecimientos))
            })

    df_costos_nuevo = pd.DataFrame(resultados)

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con SIRTAC por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con SIRTAC por local")

    # ===============================
    # IIBB SANTA FE
    # ===============================

    df_base = pd.read_excel(archivo, sheet_name="BASE_NUMERICA_CON_LOCALES")

    mask = df_base["descripcion"].str.contains("ib santa fe", case=False, na=False)
    df_filtrado = df_base.loc[mask].copy()

    df_agregado = (
        df_filtrado.groupby("nombre_local")
        .agg({
            "importe": "sum",
            "establecimiento": lambda x: ",".join(sorted(set(x.astype(str))))
        })
        .reset_index()
    )

    df_costos_nuevo = pd.DataFrame({
        "LOCAL": df_agregado["nombre_local"],
        "DESCRIPCION": "Retención IIBB Soportada - SANTA FE",
        "IMPORTE": df_agregado["importe"],
        "ESTABLECIMIENTO/S": df_agregado["establecimiento"]
    })

    try:
        df_costos_existente = pd.read_excel(archivo, sheet_name="COSTOS")
        df_costos_final = pd.concat([df_costos_existente, df_costos_nuevo], ignore_index=True)
    except:
        df_costos_final = df_costos_nuevo

    with pd.ExcelWriter(archivo, engine="openpyxl", mode="a", if_sheet_exists="replace") as writer:
        df_costos_final.to_excel(writer, sheet_name="COSTOS", index=False)

    print("✅ Hoja COSTOS actualizada correctamente con IIBB Santa Fe por local")
    logger.info("✅ Hoja COSTOS actualizada correctamente con IIBB Santa Fe por local")


    return archivo


# ======================================================
# TASK 3: LOAD
# (ASIENTO_SAP + NETO/BRUTO + validación Debe/Haber)
# ======================================================

def load_master(base_path: Path, archivo: Path, logger: logging.Logger) -> Path:
    import pandas as pd

    # =========================
    # ASIENTO_SAP con COSTOS
    # =========================

    archivo_costos = archivo
    archivo_cuentas = base_path / "cuentas.xlsx"
    archivo_locales = base_path / "locales.xlsx"

    df_costos = pd.read_excel(archivo_costos, sheet_name="COSTOS")
    df_cuentas = pd.read_excel(archivo_cuentas, sheet_name="MASTER")
    df_locales = pd.read_excel(archivo_locales, sheet_name="dimensiones")

    # Renombrar columnas cuentas
    df_cuentas = df_cuentas.rename(columns={
        df_cuentas.columns[0]: "Cuenta de mayor/Código SN",
        df_cuentas.columns[1]: "Comentarios",
        df_cuentas.columns[2]: "DESCRIPCION"
    })

    # Renombrar columnas locales
    df_locales = df_locales.rename(columns={
        df_locales.columns[1]: "LOCAL",
        df_locales.columns[2]: "Unidad de Negocio",
        df_locales.columns[3]: "Área",
        df_locales.columns[4]: "Lugar/Cliente",
        df_locales.columns[5]: "Proveedor/Servicio",
        df_locales.columns[6]: "Rubro/Marca"
    })

    # Merge COSTOS + CUENTAS
    df_merged = pd.merge(
        df_costos,
        df_cuentas[
            ["DESCRIPCION", "Cuenta de mayor/Código SN", "Comentarios"]
        ],
        on="DESCRIPCION",
        how="left"
    )

    # Débito / Crédito
    debitos_descripciones = [
        "costos comerciales",
        "costos financieros",
        "IVA CRÉD FISCAL TARJETAS DE CRÉDITO",
        "Retención IIBB Soportada - CABA",
        "Retención IIBB Soportada - TUCUMAN",
        "Percepción IVA RG 2408",
        "SIRTAC - Sistema retención tarjetas de Crédito",
        "gastos promo",
        "Retención IIBB Soportada - SANTA FE"
    ]

    df_merged["DESCRIPCION_lower"] = df_merged["DESCRIPCION"].str.lower()
    debitos_lower = [d.lower() for d in debitos_descripciones]

    df_merged["Débito"] = df_merged.apply(
        lambda r: r["IMPORTE"] if r["DESCRIPCION_lower"] in debitos_lower else 0,
        axis=1
    )

    df_merged["Crédito"] = 0

    # ASIENTO base
    df_asiento = pd.DataFrame({
        "Cuenta de mayor/Código SN": df_merged["Cuenta de mayor/Código SN"],
        "Débito": df_merged["Débito"],
        "Crédito": df_merged["Crédito"],
        "Comentarios": df_merged["Comentarios"].fillna(""),
        "Unidad de Negocio": "",
        "Área": "",
        "Lugar/Cliente": "",
        "Proveedor/Servicio": "",
        "Rubro/Marca": "",
        "LOCAL": df_merged["LOCAL"]
    })

    # Merge con dimensiones
    df_asiento = pd.merge(
        df_asiento,
        df_locales[
            [
                "LOCAL",
                "Unidad de Negocio",
                "Área",
                "Lugar/Cliente",
                "Proveedor/Servicio",
                "Rubro/Marca"
            ]
        ],
        on="LOCAL",
        how="left",
        suffixes=("", "_loc")
    )

    for col in [
        "Unidad de Negocio",
        "Área",
        "Lugar/Cliente",
        "Proveedor/Servicio",
        "Rubro/Marca"
    ]:
        df_asiento[col] = df_asiento[f"{col}_loc"]
        df_asiento.drop(columns=[f"{col}_loc"], inplace=True)

    # Guardar ASIENTO_SAP
    with pd.ExcelWriter(
        archivo_costos,
        engine="openpyxl",
        mode="a",
        if_sheet_exists="replace"
    ) as writer:
        df_asiento.to_excel(writer, sheet_name="ASIENTO_SAP", index=False)

    logger.info("✅ ASIENTO_SAP generado con cuentas y dimensiones por LOCAL")

    # =========================
    # MONTO BRUTO
    # =========================

    archivo_neto_bruto = base_path / "neto-bruto.xlsx"

    df_asiento_existente = pd.read_excel(
        archivo_costos,
        sheet_name="ASIENTO_SAP"
    )

    df_neto = pd.read_excel(
        archivo_neto_bruto,
        sheet_name="Hoja6"
    )

    df_neto_asiento = pd.DataFrame({
        "Cuenta de mayor/Código SN": "1.1.030.40.004",
        "Débito": 0,
        "Crédito": df_neto["Suma de TOTAL_BRUTO"],
        "Comentarios": "Mastercard",
        "Unidad de Negocio": "",
        "Área": "",
        "Lugar/Cliente": "",
        "Proveedor/Servicio": "",
        "Rubro/Marca": "",
        "LOCAL": df_neto["LOCALES"]
    })

    df_neto_asiento = pd.merge(
        df_neto_asiento,
        df_locales[
            [
                "LOCAL",
                "Unidad de Negocio",
                "Área",
                "Lugar/Cliente",
                "Proveedor/Servicio",
                "Rubro/Marca"
            ]
        ],
        on="LOCAL",
        how="left",
        suffixes=("", "_loc")
    )

    for col in [
        "Unidad de Negocio",
        "Área",
        "Lugar/Cliente",
        "Proveedor/Servicio",
        "Rubro/Marca"
    ]:
        df_neto_asiento[col] = df_neto_asiento[f"{col}_loc"]
        df_neto_asiento.drop(columns=[f"{col}_loc"], inplace=True)

    df_asiento_final = pd.concat(
        [df_asiento_existente, df_neto_asiento],
        ignore_index=True
    )

    # =========================
    # MONTO NETO
    # =========================

    df_neto = pd.read_excel(
        archivo_neto_bruto,
        sheet_name="Hoja6"
    )

    df_cuentas = pd.read_excel(
        archivo_cuentas,
        sheet_name="MASTER"
    )

    df_cuentas = df_cuentas.rename(columns={
        df_cuentas.columns[0]: "Cuenta_de_mayor_codigo",
        df_cuentas.columns[1]: "Cuenta_de_mayor_nombre",
        df_cuentas.columns[2]: "DESCRIPCION"
    })

    df_merge_cuentas = pd.merge(
        df_neto,
        df_cuentas[
            ["DESCRIPCION", "Cuenta_de_mayor_codigo", "Cuenta_de_mayor_nombre"]
        ],
        left_on="LOCALES",
        right_on="DESCRIPCION",
        how="left"
    )

    df_merge_cuentas["Cuenta_de_mayor_codigo"] = (
        df_merge_cuentas["Cuenta_de_mayor_codigo"]
        .fillna("1.1.030.40.100")
    )

    df_merge_cuentas["Cuenta_de_mayor_nombre"] = (
        df_merge_cuentas["Cuenta_de_mayor_nombre"]
        .fillna("Depósitos Tarjetas De Crédito A Aplicar")
    )

    df_neto_asiento = pd.DataFrame({
        "Cuenta de mayor/Código SN": df_merge_cuentas["Cuenta_de_mayor_codigo"],
        "Débito": df_merge_cuentas["Suma de TOTAL_NETO"],
        "Crédito": 0,
        "Comentarios": df_merge_cuentas["Cuenta_de_mayor_nombre"],
        "Unidad de Negocio": "",
        "Área": "",
        "Lugar/Cliente": "",
        "Proveedor/Servicio": "",
        "Rubro/Marca": "",
        "LOCAL": df_merge_cuentas["LOCALES"]
    })

    df_neto_asiento = pd.merge(
        df_neto_asiento,
        df_locales[
            [
                "LOCAL",
                "Unidad de Negocio",
                "Área",
                "Lugar/Cliente",
                "Proveedor/Servicio",
                "Rubro/Marca"
            ]
        ],
        on="LOCAL",
        how="left",
        suffixes=("", "_loc")
    )

    for col in [
        "Unidad de Negocio",
        "Área",
        "Lugar/Cliente",
        "Proveedor/Servicio",
        "Rubro/Marca"
    ]:
        df_neto_asiento[col] = df_neto_asiento[f"{col}_loc"]
        df_neto_asiento.drop(columns=[f"{col}_loc"], inplace=True)

    df_asiento_final = pd.concat(
        [df_asiento_final, df_neto_asiento],
        ignore_index=True
    )

    # Guardar ASIENTO_SAP final
    with pd.ExcelWriter(
        archivo_costos,
        engine="openpyxl",
        mode="a",
        if_sheet_exists="replace"
    ) as writer:
        df_asiento_final.to_excel(writer, sheet_name="ASIENTO_SAP", index=False)

    # =========================
    # CHECK DEBE / HABER
    # =========================

    total_debe = df_asiento_final["Débito"].sum()
    total_haber = df_asiento_final["Crédito"].sum()

    logger.info(f"💰 Total Débito: {total_debe:,.2f}")
    logger.info(f"💰 Total Crédito: {total_haber:,.2f}")

    if abs(total_debe - total_haber) < 0.01:
        logger.info("✅ Debe y Haber coinciden")
    else:
        logger.warning("⚠ ATENCIÓN: Debe y Haber NO coinciden")

    logger.info("=== FIN PROCESO MASTER ===")
    return archivo



def run_all(base_path: Path) -> Path:
    logger = setup_logger(base_path)

    excel_path = extract_master(base_path, logger)
    excel_path = transform_master(base_path, excel_path, logger)
    excel_path = load_master(base_path, excel_path, logger)

    return excel_path
