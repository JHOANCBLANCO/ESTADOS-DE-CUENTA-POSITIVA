import tkinter as tk
from tkinter import filedialog, scrolledtext, messagebox, ttk
import polars as pl
import os
import threading
import queue
import csv
import tempfile

# --- LÓGICA CORE ETL (POLARS) ---

def detect_delimiter(file_path):
    try:
        with open(file_path, 'r', encoding='latin1') as f:
            sample = f.read(4096)
        if not sample: return None
        
        try:
            sniffer = csv.Sniffer()
            dialect = sniffer.sniff(sample, delimiters=[',', ';', '\t', '|', ':'])
            return dialect.delimiter
        except:
            pass
            
        candidates = [';', '\t', '|', ',', ':']
        best_delim = None
        max_avg_count = 0
        lines = [line for line in sample.split('\n') if line.strip()]
        if not lines: return None
        lines_to_check = lines[:5]
        
        for delim in candidates:
            counts = [line.count(delim) for line in lines_to_check]
            if len(counts) > 0:
                avg = sum(counts) / len(counts)
                if avg >= 1 and avg > max_avg_count:
                    max_avg_count = avg
                    best_delim = delim
        return best_delim
    except Exception:
        return None

class ColumnMapper(tk.Toplevel):
    def __init__(self, parent, file_headers, required_fields, preview_df=None):
        super().__init__(parent)
        self.title("Mapeo Dinámico de Columnas (ETL Universal)")
        self.geometry("950x700")
        self.result = None
        self.file_headers = [""] + file_headers 
        self.required_fields = required_fields
        self.mapping_vars = {}
        self.manual_vars = {}

        instructions = (
            "1. Asocia las columnas de tu archivo (centro) con las de la estructura requerida (izquierda).\n"
            "2. Si el archivo NO tiene el dato, escribe un VALOR FIJO en la casilla 'O Valor Fijo' (derecha).\n"
            "MAGIA: Si dejas fech_ini_liq y fech_fin_liq en blanco, el sistema las calculará solas usando ano_per y mes_per."
        )
        ttk.Label(self, text=instructions, font=('Helvetica', 10, 'bold'), justify='left', foreground="#107C41").pack(pady=(10, 5))

        map_frame = ttk.Frame(self)
        map_frame.pack(fill='both', expand=True, padx=10, pady=5)
        
        canvas = tk.Canvas(map_frame)
        scrollbar = ttk.Scrollbar(map_frame, orient="vertical", command=canvas.yview)
        scrollable_frame = ttk.Frame(canvas)

        scrollable_frame.bind("<Configure>", lambda e: canvas.configure(scrollregion=canvas.bbox("all")))
        canvas.create_window((0, 0), window=scrollable_frame, anchor="nw")
        canvas.configure(yscrollcommand=scrollbar.set)

        canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")
        
        header_frame = ttk.Frame(scrollable_frame)
        header_frame.pack(fill='x', pady=5)
        ttk.Label(header_frame, text="Columna Final Requerida", width=35, font=('Helvetica', 9, 'bold')).pack(side='left')
        ttk.Label(header_frame, text="Columna Archivo (Seleccionar)", width=35, font=('Helvetica', 9, 'bold')).pack(side='left', padx=5)
        ttk.Label(header_frame, text="O Valor Fijo (Escribir)", width=20, font=('Helvetica', 9, 'bold')).pack(side='left', padx=5)

        for col_name in required_fields:
            row_frame = ttk.Frame(scrollable_frame)
            row_frame.pack(fill='x', pady=2)
            ttk.Label(row_frame, text=f"{col_name}", width=35, anchor='w').pack(side='left')
            
            var = tk.StringVar()
            combo = ttk.Combobox(row_frame, textvariable=var, values=self.file_headers, state='readonly', width=35)
            combo.pack(side='left', padx=5)
            self.mapping_vars[col_name] = var
            
            for header in file_headers:
                if header.lower().strip() == col_name.lower().strip():
                    combo.set(header)
                    break
            
            manual_var = tk.StringVar()
            entry = ttk.Entry(row_frame, textvariable=manual_var, width=20)
            entry.pack(side='left', padx=5)
            self.manual_vars[col_name] = manual_var
        
        if preview_df is not None and len(preview_df) > 0:
            ttk.Label(self, text="Vista Previa del Archivo Original (Primeras 3 filas):", font=('Helvetica', 10, 'bold')).pack(pady=(15, 5))
            preview_frame = ttk.Frame(self)
            preview_frame.pack(fill='x', padx=10, pady=5, side='bottom')
            
            cols = preview_df.columns
            tree = ttk.Treeview(preview_frame, columns=cols, show='headings', height=3)
            for col in cols:
                tree.heading(col, text=col)
                tree.column(col, width=100, anchor='w')
                
            for row in preview_df.iter_rows():
                tree.insert("", "end", values=list(row))
                
            h_scroll = ttk.Scrollbar(preview_frame, orient="horizontal", command=tree.xview)
            tree.configure(xscrollcommand=h_scroll.set)
            h_scroll.pack(side='bottom', fill='x')
            tree.pack(side='top', fill='x', expand=True)

        ttk.Button(self, text="Confirmar Mapeo", command=self.confirm).pack(pady=10)

    def confirm(self):
        result = {}
        for k, v in self.mapping_vars.items():
            manual_val = self.manual_vars[k].get().strip()
            combo_val = v.get()
            if manual_val:
                result[k] = f"CONST:{manual_val}"
            elif combo_val:
                result[k] = combo_val
        self.result = result
        self.destroy()

def run_polars_etl(input_filepaths, delimiter, output_type, mapping, final_columns, progress_queue):
    try:
        progress_queue.put("LOG: Iniciando procesamiento ETL Universal con motor Polars...")

        total_bad_rows = 0

        for file_path in input_filepaths:
            progress_queue.put(f"LOG: Validando estructura y aislando errores en: {os.path.basename(file_path)}...")
            
            dir_name = os.path.dirname(file_path)
            base_name = os.path.splitext(os.path.basename(file_path))[0]
            
            # Crear el archivo temporal en la carpeta segura de temporales de Windows, oculto al usuario
            fd, temp_good = tempfile.mkstemp(suffix=".csv", prefix=f"ETL_TEMP_{base_name}_")
            os.close(fd) # Cerramos el handle de bajo nivel, lo abriremos con python normal despues
            
            file_errors = os.path.join(dir_name, f"{base_name}_ERRORES_FILAS.csv")
            
            bad_rows_count = 0
            
            with open(file_path, 'r', encoding='utf-8', errors='replace') as infile, \
                 open(temp_good, 'w', encoding='utf-8', newline='') as outfile, \
                 open(file_errors, 'w', encoding='utf-8', newline='') as errfile:
                 
                reader = csv.reader(infile, delimiter=delimiter)
                writer_good = csv.writer(outfile, delimiter=delimiter)
                writer_err = csv.writer(errfile, delimiter=delimiter)
                
                try:
                    raw_headers = next(reader)
                    # Quitar columnas vacías que vienen a la derecha (trailing empties)
                    while raw_headers and not str(raw_headers[-1]).strip():
                        raw_headers.pop()
                    
                    seen = {}
                    headers = []
                    for index, h in enumerate(raw_headers):
                        h_clean = str(h).strip() if h else f"Columna_Vacia_{index}"
                        if h_clean in seen:
                            seen[h_clean] += 1
                            headers.append(f"{h_clean}_dup{seen[h_clean]}")
                        else:
                            seen[h_clean] = 0
                            headers.append(h_clean)
                    
                    writer_good.writerow(headers)
                    expected_len = len(headers)
                    writer_err.writerow(headers + ["MOTIVO_ERROR"])
                except Exception as e:
                    progress_queue.put(f"ERROR: No se pudo leer la cabecera: {str(e)}")
                    continue
                
                for line_num, row in enumerate(reader, start=2):
                    # Revisar si la fila excede la cantidad de columnas esperadas,
                    # pero SOLO castigando a las filas que tienen DATOS más allá de la cabecera 
                    # (ignorando las comas vacías de relleno de Excel)
                    extra_data = [str(x).strip() for x in row[expected_len:]]
                    if any(extra_data):
                        bad_rows_count += 1
                        row_to_write = list(row)
                        row_to_write.append(f"Tiene datos corridos/extra (Esperadas: {expected_len})")
                        writer_err.writerow(row_to_write)
                    else:
                        # Si es menor o igual, la forzamos a cuadrar perfecto para Polars
                        good_row = row[:expected_len]
                        if len(good_row) < expected_len:
                            good_row.extend([""] * (expected_len - len(good_row)))
                        writer_good.writerow(good_row)
            
            if bad_rows_count > 0:
                progress_queue.put(f"LOG: ⚠️ Se aislaron {bad_rows_count} filas con formato incorrecto en: {os.path.basename(file_errors)}")
                total_bad_rows += bad_rows_count
            else:
                try: os.remove(file_errors)
                except: pass
                
            progress_queue.put("LOG: Cargando datos validados en motor Polars...")
            
            # Pasar lectura por buffer al 100% en memoria para evitar Memory Mapping de Windows (bloqueo del temporal)
            with open(temp_good, 'rb') as f_in:
                data_bytes = f_in.read()
                df = pl.read_csv(data_bytes, separator=delimiter, infer_schema_length=0, null_values=[""])
            del data_bytes
            
            original_cols = df.columns
            expressions = []
            
            # --- 1. Mapeo Dinámico ---
            for target_col in final_columns:
                source = mapping.get(target_col, None)
                if not source:
                     expressions.append(pl.lit("").alias(target_col))
                elif source.startswith("CONST:"):
                    val = source.split("CONST:", 1)[1]
                    expressions.append(pl.lit(val).alias(target_col))
                elif source in original_cols:
                    expressions.append(pl.col(source).alias(target_col))
                else:
                    expressions.append(pl.lit("").alias(target_col))
            
            # Crear el dataframe con la estructura final
            df_mapped = df.select(expressions)
            
            # Identificar columnas intervinientes matemáticamente
            col_tari = 'tari_liq' if output_type == 'Liquidación' else ('tari_arp' if output_type == 'Recaudo' else 'tarifa')
            col_tipo_cot = 'tipo_cot' if output_type == 'Liquidación' else ('ind_vinculacion_laboral' if output_type == 'Relaciones' else '') 
            
            # --- 2. Reemplazo Universal de Tarifas ---
            tarifa_remplazos = {
                "0.0": "0.0", "0.00000": "0.0",
                "0.00522": "0.522", "0.0052": "0.522", "0.05222": "0.522", "0.05226": "0.522",
                "0.0522": "0.522", "0.005": "0.522", "0.29": "0.522", "0.0036": "0.522",
                "0.00351": "0.522", "0.00348": "0.522", "0.04": "0.522", "0.0037": "0.522",
                "0.00414": "0.522", "0.00441": "0.522", "0.0042": "0.522", "0.00524": "0.522",
                "0.01": "0.522", "0.043": "0.522", "0.00525": "0.522",
                "0.01044": "1.044", "0.01046": "1.044", "0.01047": "1.044", "0.0104": "1.044",
                "0.02436": "2.436", "0.02346": "2.436", "0.0243": "2.436", "0.0236": "2.436", "0.024": "2.436",
                "0.0435": "4.35", "0.04362": "4.35", "0.04366": "4.35", "0.0436": "4.35",
                "0.04356": "4.35", "0.04354": "4.35", "0.00435": "4.35", "0.04352": "4.35",
                "0.04089": "4.35", "0.04375": "4.35", "0.04350": "4.35",
                "0.00696": "6.96", "0.06959": "6.96", "0.087": "6.96", "0.069": "6.96",
                "0.06960": "6.96", "0.0669": "6.96", "0.0696": "6.96"
            }
            if col_tari in df_mapped.columns:
                progress_queue.put("LOG: Unificando valores decimales de tarifa...")
                expr_tarifa = pl.col(col_tari).str.replace_all("'", "").str.strip_chars()
                try:
                    # Método nativo rápido (Polars >= 0.19.12)
                    df_mapped = df_mapped.with_columns(expr_tarifa.replace(tarifa_remplazos, default=expr_tarifa).alias(col_tari))
                except AttributeError:
                    try:
                        # Método heredado (Polars < 0.19.12)
                        df_mapped = df_mapped.with_columns(expr_tarifa.map_dict(tarifa_remplazos, default=expr_tarifa).alias(col_tari))
                    except AttributeError:
                        # Fallback seguro absoluto
                        df_mapped = df_mapped.with_columns(
                            expr_tarifa.map_elements(lambda x: tarifa_remplazos.get(x, x), return_dtype=pl.Utf8).alias(col_tari)
                        )

            # --- 3. Filtro Quitar Independientes (Según REGLA DE NEGOCIO DEL USUARIO) ---
            # Exclusivo para Liquidación y Relaciones
            if output_type in ['Liquidación', 'Relaciones'] and col_tipo_cot in df_mapped.columns and col_tari in df_mapped.columns:
                progress_queue.put(f"LOG: Aplicando filtro: Quitar Independientes ({col_tipo_cot} 1, o 2 con tarifa >= 4.35)...")
                df_mapped = df_mapped.with_columns([
                    pl.col(col_tipo_cot).str.replace_all("'", "").str.strip_chars().cast(pl.Float64, strict=False).fill_null(-1).alias('_t_cot'),
                    pl.col(col_tari).str.replace_all("'", "").str.replace(',', '.').str.strip_chars().cast(pl.Float64, strict=False).fill_null(-1).alias('_t_tar')
                ]).filter(
                    (pl.col('_t_cot') == 1) | ((pl.col('_t_cot') == 2) & (pl.col('_t_tar') >= 4.35))
                ).drop(['_t_cot', '_t_tar'])

            # --- 4. Generación Fechas (Liquidación) ---
            if output_type == 'Liquidación':
                if 'ano_per' in df_mapped.columns and 'mes_per' in df_mapped.columns:
                    progress_queue.put("LOG: Calculando periodos (fech_ini_liq, fech_fin_liq)...")
                    df_mapped = df_mapped.with_columns([
                        pl.col('ano_per').str.replace_all("'", "").str.strip_chars().cast(pl.Float64, strict=False).cast(pl.Int32, strict=False).alias('_ano'),
                        pl.col('mes_per').str.replace_all("'", "").str.strip_chars().cast(pl.Float64, strict=False).cast(pl.Int32, strict=False).alias('_mes')
                    ]).with_columns(
                        pl.format("01/{}/{}", pl.col('_mes').cast(pl.Utf8).str.zfill(2), pl.col('_ano').cast(pl.Utf8)).alias("fech_ini_liq"),
                        pl.date(pl.col('_ano'), pl.col('_mes'), 1).alias('_base')
                    ).with_columns(
                        pl.col('_base').dt.offset_by("1mo").dt.offset_by("-1d").dt.strftime("%d/%m/%Y").alias("fech_fin_liq")
                    ).drop(['_ano', '_mes', '_base'])

            # --- 4.5. Limpieza Específica (Recaudo) ---
            if output_type == 'Recaudo':
                novedades_cols = ['nov_ing', 'nov_ret', 'nov_vsp', 'nov_vte', 'nov_vst', 'nov_sln', 'nov_ige', 'nov_lma', 'nov_vac', 'nov_vct']
                
                # Novedades: Reemplazar cualquier texto por X, dejar vacío si no hay texto
                for col in df_mapped.columns:
                    if col.lower() in novedades_cols:
                        df_mapped = df_mapped.with_columns(
                            pl.when(pl.col(col).cast(pl.Utf8, strict=False).fill_null('').str.contains(r'[a-zA-Z]'))
                            .then(pl.lit('X'))
                            .otherwise(pl.lit(''))
                            .alias(col)
                        )
                
                # fech_pago: Convertir 'YYYY-MM-DD HH:MM:SS.SSS' a 'DD/MM/YYYY'
                if 'fech_pago' in df_mapped.columns:
                    progress_queue.put("LOG: Formateando fech_pago a DD/MM/YYYY...")
                    expr_fecha = pl.col('fech_pago').fill_null('').str.replace_all("'", "").str.strip_chars()
                    df_mapped = df_mapped.with_columns(
                        pl.when(expr_fecha.str.contains(r"^\d{4}-\d{2}-\d{2}"))
                        .then(
                            expr_fecha.str.slice(0, 10)
                            .str.strptime(pl.Date, format="%Y-%m-%d", strict=False)
                            .dt.strftime("%d/%m/%Y")
                            .fill_null(expr_fecha)
                        )
                        .otherwise(expr_fecha)
                        .alias('fech_pago')
                    )

            # --- 4.6. Limpieza Específica (Relaciones) ---
            if output_type == 'Relaciones':
                for col_name in ['fecha_inicio_vinculacion', 'fecha_fin_vinculacion']:
                    if col_name in df_mapped.columns:
                        progress_queue.put(f"LOG: Limpiando horas de {col_name}...")
                        expr_fecha = pl.col(col_name).fill_null('').str.replace_all("'", "").str.strip_chars()
                        # Cortar si hay un espacio (que usualmente separa fecha de la hora como en '2023-01-01 00:00:00')
                        df_mapped = df_mapped.with_columns(
                            pl.when(expr_fecha.str.contains(" "))
                            .then(expr_fecha.str.replace(r"\s+.*", "")) # Remove everything after the first space
                            .otherwise(expr_fecha)
                            .alias(col_name)
                        )

            # --- 5. Casteo Estrícto a String para proteger Notación Científica ---
            # Asegurar que todas las columnas en la estructura final se exporten puras.
            progress_queue.put("LOG: Blindando IDs contra notación científica...")
            for col in final_columns:
                if col in df_mapped.columns:
                    df_mapped = df_mapped.with_columns(pl.col(col).cast(pl.Utf8).fill_null("").str.replace_all("'", "").str.strip_chars())

            # --- 6. Exportar (Sobreescritura directa al Output) ---
            dir_name = os.path.dirname(file_path)
            base_name = os.path.splitext(os.path.basename(file_path))[0]
            output_path = os.path.join(dir_name, f"{base_name}_{output_type.upper()}_PROCESADO.csv")
            
            progress_queue.put(f"LOG: Escribiendo a disco: {os.path.basename(output_path)}...")
            
            # IMPORTANTE: Reordenar estricto al arrary requerido por si se colaron columnas intermedias
            df_mapped = df_mapped.select(final_columns)
            
            # --- NUEVO: Eliminar duplicados exactos ---
            progress_queue.put("LOG: Eliminando filas exactamente duplicadas...")
            original_count = df_mapped.height
            df_mapped = df_mapped.unique(maintain_order=True)
            if original_count > df_mapped.height:
                progress_queue.put(f"LOG: Se eliminaron {original_count - df_mapped.height} filas duplicadas.")
            
            df_mapped.write_csv(output_path, separator=",", quote_style="never")
            progress_queue.put(f"LOG: -> Listo. ({df_mapped.height} filas resultantes)")
            
            # --- LIMPIEZA DE MEMORIA Y ARCHIVO TEMPORAL ---
            # Polars hace "memory mapping" en Windows, bloqueando el archivo. 
            # Borrar las variables y forzar al recolector de basura suelta el archivo.
            del df
            del df_mapped
            import gc
            gc.collect()

            try:
                if os.path.exists(temp_good):
                    os.remove(temp_good)
            except Exception as e:
                progress_queue.put(f"LOG: Nota final - El temporal quedó bloqueado por Windows: {e}")

        if total_bad_rows > 0:
            progress_queue.put("SUCCESS_WITH_ERRORS")
        else:
            progress_queue.put("SUCCESS")

    except Exception as e:
        import traceback
        progress_queue.put(f"ERROR: {str(e)}\n{traceback.format_exc()}")


# --- GUI (Frontend) ---

class ETLApp:
    def __init__(self, root):
        self.root = root
        self.root.title("ETL Universal Polars (Recaudo, Relaciones, Liquidación)")
        self.root.geometry("700x600")

        self.input_filepaths = []
        self.mapping_result = None
        self.progress_queue = queue.Queue()

        # ESTRUCTURAS EXACTAS REQUERIDAS POR EL USUARIO
        self.structures = {
            'Liquidación': ['id_eliq', 'tdoc_apo', 'ndoc_apo', 'ndoc_afi', 'tipo_vin', 'ano_per', 'mes_per', 'salario_bas_liq', 'valor_ibc_liq', 'fech_ini_liq', 'fech_fin_liq', 'dias_liq', 'clase_rie_liq', 'tari_liq', 'cotiz_obl_liq', 'cotiz_obl_liq_aju'],
            'Recaudo': ['ano_per', 'mes_per', 'ndoc_apo', 'ndoc_afi', 'salario_bas', 'valor_ibc', 'tari_arp', 'cotiz_obl', 'dias_cot', 'nov_ing', 'nov_ret', 'nov_vsp', 'nov_vte', 'nov_vst', 'nov_sln', 'nov_ige', 'nov_lma', 'nov_vac', 'nov_vct', 'dias_irp', 'fech_pago', 'codi_ope', 'nume_rad'],
            'Relaciones': ['id_tipo_doc_emp', 'id_empresa', 'id_tipo_doc', 'id_persona', 'nombre1', 'nombre2', 'apellido1', 'apellido2', 'fecha_inicio_vinculacion', 'fecha_fin_vinculacion', 'ind_vinculacion_laboral', 'tarifa']
        }

        style = ttk.Style()
        style.theme_use('clam')
        style.configure("TButton", padding=6, relief="flat", background="#107C41", foreground="white") 
        style.map("TButton", background=[('active', '#0B592D')])
        
        main_frame = ttk.Frame(root, padding="15")
        main_frame.pack(expand=True, fill='both')

        type_frame = ttk.LabelFrame(main_frame, text="1. Configuracion del Archivo")
        type_frame.pack(fill=tk.X, pady=5, ipadx=5, ipady=5)
        ttk.Label(type_frame, text="Tipo de Estructura Final (Molde):").pack(side=tk.LEFT, padx=5)
        self.type_var = tk.StringVar(value="Liquidación")
        ttk.Combobox(type_frame, textvariable=self.type_var, values=list(self.structures.keys()), state="readonly").pack(side=tk.LEFT, padx=5)

        file_frame = ttk.Frame(main_frame)
        file_frame.pack(fill=tk.X, pady=10)
        self.file_label = ttk.Label(file_frame, text="Ningún archivo seleccionado")
        self.file_label.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=5)
        ttk.Button(file_frame, text="2. Seleccionar CSV Base", command=self.browse_files).pack(side=tk.RIGHT)

        delimiters_frame = ttk.LabelFrame(main_frame, text="3. Separador del Archivo (Autodetectado)")
        delimiters_frame.pack(fill=tk.X, pady=5, ipadx=5, ipady=5)
        self.tab_var = tk.BooleanVar(); self.semicolon_var = tk.BooleanVar(); self.comma_var = tk.BooleanVar()
        self.other_var = tk.BooleanVar(); self.other_text_var = tk.StringVar()
        ttk.Checkbutton(delimiters_frame, text="Tabulación", variable=self.tab_var).pack(side=tk.LEFT, padx=5)
        ttk.Checkbutton(delimiters_frame, text="Punto y coma", variable=self.semicolon_var).pack(side=tk.LEFT, padx=5)
        ttk.Checkbutton(delimiters_frame, text="Coma", variable=self.comma_var).pack(side=tk.LEFT, padx=5)
        ttk.Checkbutton(delimiters_frame, text="Otro:", variable=self.other_var).pack(side=tk.LEFT, padx=5)
        ttk.Entry(delimiters_frame, textvariable=self.other_text_var, width=5).pack(side=tk.LEFT)
        
        self.map_button = ttk.Button(main_frame, text="4. Mapear e Iniciar Transformación", command=self.open_mapping, state="disabled")
        self.map_button.pack(pady=15, fill=tk.X, ipady=4)

        log_frame = ttk.Frame(main_frame)
        log_frame.pack(fill=tk.BOTH, expand=True)
        self.log_text = scrolledtext.ScrolledText(log_frame, state='disabled', height=10)
        self.log_text.pack(fill=tk.BOTH, expand=True)

    def browse_files(self):
        filepaths = filedialog.askopenfilenames(filetypes=[("Archivos CSV", "*.csv"), ("Todos", "*.*")])
        if filepaths:
            self.input_filepaths = filepaths
            self.file_label.config(text=f"{len(filepaths)} archivos" if len(filepaths)>1 else os.path.basename(filepaths[0]))
            self.tab_var.set(False); self.semicolon_var.set(False); self.comma_var.set(False); self.other_var.set(False); self.other_text_var.set("")
            
            detected = detect_delimiter(filepaths[0])
            if detected == '\t': self.tab_var.set(True)
            elif detected == ';': self.semicolon_var.set(True)
            elif detected == ',': self.comma_var.set(True)
            else: self.comma_var.set(True)

            self.map_button.config(state="normal")
            self.log_message(f"Cargado. Separador principal inferido listado arriba.")

    def get_delimiter(self):
        if self.tab_var.get(): return '\t'
        if self.semicolon_var.get(): return ';'
        if self.comma_var.get(): return ','
        if self.other_var.get(): return self.other_text_var.get()
        return ',' 

    def open_mapping(self):
        delim = self.get_delimiter()
        file_path = self.input_filepaths[0]
        try:
            import csv
            with open(file_path, 'r', encoding='utf-8', errors='replace') as f:
                reader = csv.reader(f, delimiter=delim)
                try:
                    raw_headers = next(reader)
                except StopIteration:
                    raw_headers = []
                
                seen = {}
                headers = []
                for index, h in enumerate(raw_headers):
                    h_clean = str(h).strip() if h else f"Columna_Vacia_{index}"
                    if h_clean in seen:
                        seen[h_clean] += 1
                        headers.append(f"{h_clean}_dup{seen[h_clean]}")
                    else:
                        seen[h_clean] = 0
                        headers.append(h_clean)

                preview_data = []
                for _ in range(5):
                    try:
                        row = next(reader)
                        if len(row) < len(headers): row.extend([""] * (len(headers) - len(row)))
                        elif len(row) > len(headers): row = row[:len(headers)]
                        preview_data.append(row)
                    except StopIteration:
                        break
            
            preview_dict = {h: [] for h in headers}
            for row in preview_data:
                for i, h in enumerate(headers):
                    preview_dict[h].append(row[i])
            df_preview = pl.DataFrame(preview_dict)
            
            req_fields_list = self.structures[self.type_var.get()]
            
            # Insert required hidden fields that the logic depends on if they aren't explicitly in the final output mold
            # Example: 'tipo_cot' is needed for Liquidacion and Relaciones logic, but might not be in the output mold.
            logic_fields = req_fields_list.copy()
            if self.type_var.get() in ['Liquidación', 'Relaciones'] and 'tipo_cot' not in logic_fields:
                logic_fields.append('tipo_cot')
            
            mapper = ColumnMapper(self.root, headers, logic_fields, preview_df=df_preview)
            self.root.wait_window(mapper)
            
            if mapper.result:
                self.mapping_result = mapper.result
                self.start_process()
            else:
                self.log_message("Mapeo cancelado.")
        except Exception as e:
            messagebox.showerror("Error", f"No se pudo leer el archivo con ese separador.\nDetalles: {e}")

    def start_process(self):
        self.map_button.config(state='disabled')
        delim = self.get_delimiter()
        t_type = self.type_var.get()
        final_cols = self.structures[t_type]
        
        threading.Thread(
            target=run_polars_etl,
            args=(self.input_filepaths, delim, t_type, self.mapping_result, final_cols, self.progress_queue),
            daemon=True
        ).start()
        self.root.after(100, self.check_queue)

    def check_queue(self):
        try:
            while True:
                msg = self.progress_queue.get_nowait()
                if msg.startswith("LOG:"):
                    self.log_message(msg[4:])
                elif msg == "SUCCESS":
                    messagebox.showinfo("Completado", "El Archivo fue generado Exitosamente en formato CSV.")
                    self.map_button.config(state='normal')
                    return
                elif msg == "SUCCESS_WITH_ERRORS":
                    messagebox.showwarning("Completado con Observaciones", "El archivo fue procesado, pero se encontraron filas con estructura incorrecta o errores.\n\nPor favor, revisa la consola y el archivo que termina en '_ERRORES_FILAS.csv' para corregirlas.")
                    self.map_button.config(state='normal')
                    return
                elif msg.startswith("ERROR:"):
                    messagebox.showerror("Error de Proceso", msg[6:])
                    self.map_button.config(state='normal')
                    return
        except queue.Empty:
            pass
        self.root.after(100, self.check_queue)

    def log_message(self, message):
        self.log_text.config(state='normal')
        self.log_text.insert(tk.END, message + "\n")
        self.log_text.yview(tk.END)
        self.log_text.config(state='disabled')

if __name__ == "__main__":
    root = tk.Tk()
    app = ETLApp(root)
    root.mainloop()
