#include "kernel_memory.h"

// ============================================================
// Gestión de estado
// ============================================================

t_km_state* km_state_crear(t_log* logger, const char* scripts_basepath,
                            const char* allocation_strategy,
                            int compaction_delay_ms, int instruction_delay_ms,
                            uint32_t segment_max_size) {
    t_km_state* state = malloc(sizeof(t_km_state));
    state->procesos_por_pid    = dictionary_create();
    state->segmentos_globales  = list_create();
    state->sticks              = list_create();
    state->swap                = NULL;
    state->memoria_total       = 0;
    state->segment_max_size    = segment_max_size;
    state->fd_scheduler        = -1;
    state->fd_scheduler_notif  = -1;
    state->scripts_basepath    = string_duplicate((char*) scripts_basepath);
    state->allocation_strategy = string_duplicate((char*) allocation_strategy);
    state->compaction_delay_ms  = compaction_delay_ms;
    state->instruction_delay_ms = instruction_delay_ms;
    state->logger               = logger;
    pthread_mutex_init(&state->mutex, NULL);
    pthread_mutex_init(&state->mutex_scheduler, NULL);
    return state;
}

static void destruir_segmento_suspendido(void* value) {
    t_km_segmento_suspendido* ss = (t_km_segmento_suspendido*) value;
    list_destroy_and_destroy_elements(ss->bloques, free);
    free(ss);
}

static void destruir_proceso(void* value) {
    t_km_proceso* p = (t_km_proceso*) value;
    list_destroy_and_destroy_elements(p->instrucciones, free);
    // Los t_km_segmento* son liberados vía segmentos_globales; aquí solo destruimos el dict
    dictionary_destroy(p->segmentos);
    dictionary_destroy_and_destroy_elements(p->segmentos_suspendidos, destruir_segmento_suspendido);
    free(p);
}

static void destruir_stick(void* value) {
    t_km_stick* stick = (t_km_stick*) value;
    queue_destroy(stick->trabajos);
    pthread_mutex_destroy(&stick->mutex_trabajos);
    pthread_cond_destroy(&stick->cond_trabajo);
    free(stick);
}

void km_state_destruir(t_km_state* state) {
    if (!state) return;
    dictionary_destroy_and_destroy_elements(state->procesos_por_pid, destruir_proceso);
    list_destroy_and_destroy_elements(state->segmentos_globales, free);
    list_destroy_and_destroy_elements(state->sticks, destruir_stick);
    if (state->swap) {
        queue_destroy(state->swap->trabajos);
        pthread_mutex_destroy(&state->swap->mutex_trabajos);
        pthread_cond_destroy(&state->swap->cond_trabajo);
        free(state->swap->bloques_ocupados);
        free(state->swap);
    }
    pthread_mutex_destroy(&state->mutex);
    pthread_mutex_destroy(&state->mutex_scheduler);
    free(state->scripts_basepath);
    free(state->allocation_strategy);
    free(state);
}

// ============================================================
// Gestión de procesos
// ============================================================

bool km_crear_proceso(t_km_state* state, int pid, const char* path_relativo) {
    char* ruta = string_from_format("%s/%s", state->scripts_basepath, path_relativo);
    FILE* f = fopen(ruta, "r");
    free(ruta);

    if (!f) {
        log_error(state->logger, "## PID: %d - No se pudo abrir: %s", pid, path_relativo);
        return false;
    }

    t_list* instrucciones = list_create();
    char* linea = NULL;
    size_t cap = 0;
    ssize_t n;
    while ((n = getline(&linea, &cap, f)) != -1) {
        if (n > 0 && linea[n - 1] == '\n') linea[--n] = '\0';
        if (n > 0 && linea[n - 1] == '\r') linea[--n] = '\0';
        if (n > 0) list_add(instrucciones, string_duplicate(linea));
    }
    free(linea);
    fclose(f);

    t_km_proceso* proceso = malloc(sizeof(t_km_proceso));
    proceso->pid          = pid;
    proceso->instrucciones = instrucciones;
    memset(&proceso->registros, 0, sizeof(t_km_context_body));
    proceso->segmentos = dictionary_create();
    proceso->suspendido = false;
    proceso->segmentos_suspendidos = dictionary_create();

    char* key = string_from_format("%d", pid);
    pthread_mutex_lock(&state->mutex);
    dictionary_put(state->procesos_por_pid, key, proceso);
    pthread_mutex_unlock(&state->mutex);
    free(key);

    log_info(state->logger, "## PID: %d - Proceso Creado", pid);
    return true;
}

void km_finalizar_proceso(t_km_state* state, int pid) {
    char* key = string_from_format("%d", pid);
    bool libero_segmentos = false;

    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_remove(state->procesos_por_pid, key);
    free(key);

    if (proceso) {
        libero_segmentos = dictionary_size(proceso->segmentos) > 0;
        // Eliminar segmentos de la lista global (busca por puntero)
        t_list* ids = dictionary_keys(proceso->segmentos);
        int n_segs = list_size(ids);
        for (int i = 0; i < n_segs; i++) {
            char* seg_key = list_get(ids, i);
            t_km_segmento* seg = dictionary_get(proceso->segmentos, seg_key);
            if (!seg) continue;
            for (int j = 0; j < list_size(state->segmentos_globales); j++) {
                if (list_get(state->segmentos_globales, j) == seg) {
                    list_remove(state->segmentos_globales, j);
                    break;
                }
            }
            free(seg);
        }
        list_destroy(ids);
        dictionary_destroy(proceso->segmentos);

        // Si el proceso se finaliza estando suspendido, liberar también los
        // bloques de SWAP que tuviera reservados.
        t_list* ids_susp = dictionary_keys(proceso->segmentos_suspendidos);
        for (int i = 0; i < list_size(ids_susp); i++) {
            t_km_segmento_suspendido* ss =
                dictionary_get(proceso->segmentos_suspendidos, list_get(ids_susp, i));
            if (!ss) continue;
            if (state->swap) {
                for (int j = 0; j < list_size(ss->bloques); j++) {
                    int* bloque = list_get(ss->bloques, j);
                    state->swap->bloques_ocupados[*bloque] = false;
                }
            }
        }
        list_destroy(ids_susp);
        dictionary_destroy_and_destroy_elements(proceso->segmentos_suspendidos,
                                                 destruir_segmento_suspendido);

        list_destroy_and_destroy_elements(proceso->instrucciones, free);
        free(proceso);
    }

    pthread_mutex_unlock(&state->mutex);
    log_info(state->logger, "## PID: %d - Proceso Finalizado", pid);

    // Al liberar segmentos puede haber procesos suspendidos que ahora entren.
    if (libero_segmentos) km_notificar_memoria_disponible(state);
}

char* km_obtener_instruccion(t_km_state* state, int pid, uint32_t pc) {
    char* key = string_from_format("%d", pid);

    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key);
    free(key);

    if (!proceso || (int) pc >= list_size(proceso->instrucciones)) {
        pthread_mutex_unlock(&state->mutex);
        return string_duplicate("");
    }

    char* instruccion = string_duplicate(list_get(proceso->instrucciones, (int) pc));
    pthread_mutex_unlock(&state->mutex);
    return instruccion;
}

// ============================================================
// Gestión de memory sticks
// ============================================================

t_km_stick* km_agregar_stick(t_km_state* state, int fd, uint32_t tamanio,
                              const char* ip, uint32_t puerto) {
    t_km_stick* stick = malloc(sizeof(t_km_stick));
    stick->fd      = fd;
    stick->tamanio = tamanio;
    stick->puerto  = puerto;
    strncpy(stick->ip, ip, sizeof(stick->ip) - 1);
    stick->ip[sizeof(stick->ip) - 1] = '\0';

    stick->trabajos  = queue_create();
    stick->conectado = true;
    pthread_mutex_init(&stick->mutex_trabajos, NULL);
    pthread_cond_init(&stick->cond_trabajo, NULL);

    pthread_mutex_lock(&state->mutex);
    stick->base_global = state->memoria_total;
    state->memoria_total += tamanio;
    list_add(state->sticks, stick);
    pthread_mutex_unlock(&state->mutex);

    log_info(state->logger, "## Memory Stick de %u bytes Conectada", tamanio);
    return stick;
}

void km_notificar_memoria_disponible(t_km_state* state) {
    pthread_mutex_lock(&state->mutex_scheduler);
    if (state->fd_scheduler_notif != -1) {
        op_code op = KM_MEMORY_AVAILABLE;
        send(state->fd_scheduler_notif, &op, sizeof(op_code), 0);
    }
    pthread_mutex_unlock(&state->mutex_scheduler);
}

void km_notificar_memoria_corrupta(t_km_state* state) {
    pthread_mutex_lock(&state->mutex_scheduler);
    if (state->fd_scheduler_notif != -1) {
        op_code op = KM_MEMORY_CORRUPTED;
        send(state->fd_scheduler_notif, &op, sizeof(op_code), 0);
    }
    pthread_mutex_unlock(&state->mutex_scheduler);
}

// ============================================================
// Routing a sticks (lectura/escritura física)
// ============================================================

// Retorna el stick que contiene dir_fisica. Debe llamarse con state->mutex tomado.
static t_km_stick* km_encontrar_stick(t_km_state* state, uint32_t dir_fisica) {
    for (int i = 0; i < list_size(state->sticks); i++) {
        t_km_stick* stick = list_get(state->sticks, i);
        if (dir_fisica >= stick->base_global &&
            dir_fisica <  stick->base_global + stick->tamanio) {
            return stick;
        }
    }
    return NULL;
}

/*
 * Trabajo de lectura/escritura para un Memory Stick concreto. Se apila en
 * stick->trabajos y lo ejecuta el único hilo dueño del fd (atender_stick),
 * que es quien realmente hace el send()/recv(). El thread que llama a
 * km_stick_ejecutar_trabajo se bloquea en job.cond hasta que ese hilo
 * termina de procesarlo (o detecta que el stick se desconectó).
 */
typedef struct {
    bool     escritura;
    uint32_t offset_local;
    uint32_t tamanio;
    uint8_t* buffer;
    bool     ok;
    bool     listo;
    pthread_mutex_t mutex;
    pthread_cond_t  cond;
} t_km_stick_job;

static bool km_stick_ejecutar_trabajo(t_km_stick* stick, bool escritura,
                                       uint32_t offset_local, uint32_t tamanio,
                                       uint8_t* buffer) {
    t_km_stick_job job;
    job.escritura    = escritura;
    job.offset_local = offset_local;
    job.tamanio      = tamanio;
    job.buffer       = buffer;
    job.ok           = false;
    job.listo        = false;
    pthread_mutex_init(&job.mutex, NULL);
    pthread_cond_init(&job.cond, NULL);

    pthread_mutex_lock(&stick->mutex_trabajos);
    if (!stick->conectado) {
        pthread_mutex_unlock(&stick->mutex_trabajos);
        pthread_mutex_destroy(&job.mutex);
        pthread_cond_destroy(&job.cond);
        return false;
    }
    queue_push(stick->trabajos, &job);
    pthread_cond_signal(&stick->cond_trabajo);
    pthread_mutex_unlock(&stick->mutex_trabajos);

    pthread_mutex_lock(&job.mutex);
    while (!job.listo) pthread_cond_wait(&job.cond, &job.mutex);
    bool ok = job.ok;
    pthread_mutex_unlock(&job.mutex);

    pthread_mutex_destroy(&job.mutex);
    pthread_cond_destroy(&job.cond);
    return ok;
}

bool km_leer_fisico(t_km_state* state, int pid, uint32_t dir_fisica, uint32_t tamanio, uint8_t* buffer) {
    uint32_t cursor = dir_fisica;
    uint32_t leidos = 0;

    while (leidos < tamanio) {
        pthread_mutex_lock(&state->mutex);
        t_km_stick* stick = km_encontrar_stick(state, cursor);
        if (!stick) {
            pthread_mutex_unlock(&state->mutex);
            log_error(state->logger, "PID: %d - Sin stick para dir. física %u", pid, cursor);
            return false;
        }
        uint32_t offset_local = cursor - stick->base_global;
        uint32_t disponible   = stick->tamanio - offset_local;
        uint32_t a_leer = (tamanio - leidos < disponible) ? tamanio - leidos : disponible;
        pthread_mutex_unlock(&state->mutex);

        if (!km_stick_ejecutar_trabajo(stick, false, offset_local, a_leer, buffer + leidos))
            return false;

        leidos += a_leer;
        cursor += a_leer;
    }

    log_info(state->logger, "## PID: %d - Lectura - Dir. Física: %u - Tamaño: %u",
             pid, dir_fisica, tamanio);
    return true;
}

bool km_escribir_fisico(t_km_state* state, int pid, uint32_t dir_fisica, uint32_t tamanio, const uint8_t* buffer) {
    uint32_t cursor   = dir_fisica;
    uint32_t escritos = 0;

    while (escritos < tamanio) {
        pthread_mutex_lock(&state->mutex);
        t_km_stick* stick = km_encontrar_stick(state, cursor);
        if (!stick) {
            pthread_mutex_unlock(&state->mutex);
            log_error(state->logger, "PID: %d - Sin stick para dir. física %u", pid, cursor);
            return false;
        }
        uint32_t offset_local = cursor - stick->base_global;
        uint32_t disponible   = stick->tamanio - offset_local;
        uint32_t a_escribir = (tamanio - escritos < disponible) ? tamanio - escritos : disponible;
        pthread_mutex_unlock(&state->mutex);

        if (!km_stick_ejecutar_trabajo(stick, true, offset_local, a_escribir,
                                        (uint8_t*)(buffer + escritos)))
            return false;

        escritos += a_escribir;
        cursor   += a_escribir;
    }

    log_info(state->logger, "## PID: %d - Escritura - Dir. Física: %u - Tamaño: %u",
             pid, dir_fisica, tamanio);
    return true;
}

// Implementadas más abajo junto al resto de SWAP; se necesitan acá para el
// caso de escritura lógica sobre un proceso suspendido. Son static: uso
// exclusivamente interno de este archivo, igual que sus definiciones.
static bool km_swap_leer_bloque(t_km_state* state, uint32_t numero_bloque, uint8_t* buffer);
static bool km_swap_escribir_bloque(t_km_state* state, uint32_t numero_bloque, uint8_t* buffer);

// ============================================================
// Traducción lógica → física (para STDOUT/STDIN vía Scheduler)
// ============================================================

// Devuelve UINT32_MAX en caso de error. Debe llamarse CON state->mutex tomado.
static uint32_t km_traducir_logico(t_km_state* state, int pid, uint32_t dir_logica) {
    uint32_t num_seg      = dir_logica / state->segment_max_size;
    uint32_t desplazamiento = dir_logica % state->segment_max_size;

    char* key_pid = string_from_format("%d", pid);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    free(key_pid);
    if (!proceso) return UINT32_MAX;

    char* key_seg = string_from_format("%u", num_seg);
    t_km_segmento* seg = dictionary_get(proceso->segmentos, key_seg);
    free(key_seg);
    if (!seg) return UINT32_MAX;

    if (desplazamiento >= seg->limite) return UINT32_MAX;
    return seg->base + desplazamiento;
}

bool km_leer_logico(t_km_state* state, int pid, uint32_t dir_logica, uint32_t tamanio, uint8_t* buffer) {
    pthread_mutex_lock(&state->mutex);
    uint32_t dir_fisica = km_traducir_logico(state, pid, dir_logica);
    pthread_mutex_unlock(&state->mutex);

    if (dir_fisica == UINT32_MAX) {
        log_error(state->logger, "PID: %d - Error traducción lógica: %u", pid, dir_logica);
        return false;
    }
    return km_leer_fisico(state, pid, dir_fisica, tamanio, buffer);
}

/*
 * Escribe dentro de un segmento que ya está en SWAP (no en la tabla activa
 * de segmentos). Como un bloque de SWAP puede contener datos que no son
 * enteramente de esta escritura, cuando no la cubre completa hace
 * read-modify-write. Debe llamarse CON state->mutex tomado.
 */
static bool km_escribir_logico_en_swap(t_km_state* state, t_km_segmento_suspendido* ss,
                                        uint32_t desplazamiento, uint32_t tamanio,
                                        const uint8_t* buffer) {
    uint32_t block_size = state->swap->block_size;
    uint32_t escrito = 0;

    while (escrito < tamanio) {
        uint32_t pos              = desplazamiento + escrito;
        uint32_t indice_bloque    = pos / block_size;
        uint32_t offset_en_bloque = pos % block_size;
        uint32_t a_escribir       = block_size - offset_en_bloque;
        if (a_escribir > tamanio - escrito) a_escribir = tamanio - escrito;

        if (indice_bloque >= (uint32_t) list_size(ss->bloques)) return false;
        int numero_bloque = *(int*) list_get(ss->bloques, indice_bloque);

        uint8_t* bloque = malloc(block_size);
        bool escritura_parcial = offset_en_bloque != 0 || a_escribir != block_size;
        if (escritura_parcial && !km_swap_leer_bloque(state, (uint32_t) numero_bloque, bloque)) {
            free(bloque);
            return false;
        }
        memcpy(bloque + offset_en_bloque, buffer + escrito, a_escribir);
        bool ok = km_swap_escribir_bloque(state, (uint32_t) numero_bloque, bloque);
        free(bloque);
        if (!ok) return false;

        escrito += a_escribir;
    }
    return true;
}

/*
 * A diferencia de km_leer_logico, esta escritura puede llegar en cualquier
 * momento después de pedida (es la respuesta asincrónica de un STDIN) — y
 * en ese lapso el proceso puede haberse suspendido por timeout mientras la
 * esperaba. Si eso pasa, su segmento ya no está en la tabla activa (se
 * evacuó a SWAP), y sin este resguardo el dato leído del usuario se perdía
 * en silencio en vez de guardarse en algún lado.
 */
bool km_escribir_logico(t_km_state* state, int pid, uint32_t dir_logica, uint32_t tamanio, const uint8_t* buffer) {
    pthread_mutex_lock(&state->mutex);

    uint32_t dir_fisica = km_traducir_logico(state, pid, dir_logica);
    if (dir_fisica != UINT32_MAX) {
        pthread_mutex_unlock(&state->mutex);
        return km_escribir_fisico(state, pid, dir_fisica, tamanio, buffer);
    }

    char* key_pid = string_from_format("%d", pid);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    free(key_pid);

    uint32_t num_seg         = dir_logica / state->segment_max_size;
    uint32_t desplazamiento  = dir_logica % state->segment_max_size;
    t_km_segmento_suspendido* ss = NULL;
    if (proceso && proceso->suspendido) {
        char* key_seg = string_from_format("%u", num_seg);
        ss = dictionary_get(proceso->segmentos_suspendidos, key_seg);
        free(key_seg);
    }

    if (!ss || !state->swap || desplazamiento + tamanio > ss->tamanio) {
        pthread_mutex_unlock(&state->mutex);
        log_error(state->logger, "PID: %d - Error traducción lógica: %u", pid, dir_logica);
        return false;
    }

    bool ok = km_escribir_logico_en_swap(state, ss, desplazamiento, tamanio, buffer);
    pthread_mutex_unlock(&state->mutex);
    return ok;
}

// ============================================================
// Gestión de segmentos (Best Fit / Worst Fit / Compactación)
// ============================================================

// Insertar en segmentos_globales manteniendo orden ascendente por base.
// Debe llamarse CON state->mutex tomado.
static void km_insertar_segmento_ordenado(t_km_state* state, t_km_segmento* seg) {
    int n = list_size(state->segmentos_globales);
    for (int i = 0; i < n; i++) {
        t_km_segmento* s = list_get(state->segmentos_globales, i);
        if (seg->base < s->base) {
            list_add_in_index(state->segmentos_globales, i, seg);
            return;
        }
    }
    list_add(state->segmentos_globales, seg);
}

// Espacio libre total (suma de huecos). Debe llamarse CON mutex tomado.
static uint32_t km_espacio_libre_total(t_km_state* state) {
    uint32_t usado = 0;
    for (int i = 0; i < list_size(state->segmentos_globales); i++) {
        t_km_segmento* s = list_get(state->segmentos_globales, i);
        usado += s->limite;
    }
    return (state->memoria_total > usado) ? state->memoria_total - usado : 0;
}

typedef struct { uint32_t base; uint32_t tamanio; bool valido; } t_hueco;

// Busca el mejor/peor hueco para tamanio_requerido. Debe llamarse CON mutex tomado.
static t_hueco km_buscar_hueco(t_km_state* state, uint32_t tamanio_requerido) {
    bool best_fit = (strcasecmp(state->allocation_strategy, "BEST") == 0);
    t_hueco elegido = {0, 0, false};
    uint32_t mejor = best_fit ? UINT32_MAX : 0;
    uint32_t cursor = 0;
    int n = list_size(state->segmentos_globales);

    for (int i = 0; i <= n; i++) {
        uint32_t fin_hueco = (i < n)
            ? ((t_km_segmento*) list_get(state->segmentos_globales, i))->base
            : state->memoria_total;

        uint32_t tam_hueco = (fin_hueco > cursor) ? fin_hueco - cursor : 0;

        if (tam_hueco >= tamanio_requerido) {
            bool es_mejor = best_fit ? (tam_hueco < mejor) : (tam_hueco > mejor);
            if (es_mejor) {
                mejor = tam_hueco;
                elegido.base    = cursor;
                elegido.tamanio = tam_hueco;
                elegido.valido  = true;
            }
        }

        if (i < n)
            cursor = ((t_km_segmento*) list_get(state->segmentos_globales, i))->base
                   + ((t_km_segmento*) list_get(state->segmentos_globales, i))->limite;
    }

    return elegido;
}

/*
 * Peek no mutante: ¿este tamaño entraría (directo o compactando), sin crear
 * nada? Lo usa el Scheduler para decidir si un proceso SUSP.BLOCK que tiene
 * un MEM_ALLOC pendiente ya puede pasar a SUSP.READY, sin que eso implique
 * reservarle memoria todavía (ver manejar_km_mem_request, operación
 * MEM_CABE).
 */
static bool km_verificar_cabe(t_km_state* state, uint32_t tamanio) {
    pthread_mutex_lock(&state->mutex);
    bool cabe = km_buscar_hueco(state, tamanio).valido
             || km_espacio_libre_total(state) >= tamanio;
    pthread_mutex_unlock(&state->mutex);
    return cabe;
}

km_resultado km_crear_segmento(t_km_state* state, int pid, uint32_t id_seg, uint32_t tamanio) {
    char* key_pid = string_from_format("%d", pid);
    char* key_seg = string_from_format("%u", id_seg);

    pthread_mutex_lock(&state->mutex);

    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    if (!proceso) {
        pthread_mutex_unlock(&state->mutex);
        free(key_pid); free(key_seg);
        return KM_RESULTADO_ERROR;
    }

    t_hueco hueco = km_buscar_hueco(state, tamanio);

    if (!hueco.valido) {
        uint32_t libre = km_espacio_libre_total(state);
        pthread_mutex_unlock(&state->mutex);
        free(key_pid); free(key_seg);
        return (libre >= tamanio) ? KM_RESULTADO_NECESITA_COMPACTAR : KM_RESULTADO_SIN_MEMORIA;
    }

    t_km_segmento* seg = malloc(sizeof(t_km_segmento));
    seg->id_segmento = id_seg;
    seg->base        = hueco.base;
    seg->limite      = tamanio;
    seg->pid         = pid;

    dictionary_put(proceso->segmentos, key_seg, seg);
    km_insertar_segmento_ordenado(state, seg);

    pthread_mutex_unlock(&state->mutex);
    free(key_pid); free(key_seg);

    log_info(state->logger, "## PID: %d - Segmento Creado %u - Tamaño: %u", pid, id_seg, tamanio);
    return KM_RESULTADO_OK;
}

/*
 * Elimina el segmento sin notificar "memoria disponible". Uso interno: la
 * usa km_desuspender_proceso para deshacer, dentro del mismo intento, los
 * segmentos que había creado cuando el RESUME no entra completo. Ese
 * deshacer no libera memoria de verdad (el neto contra el estado previo al
 * intento es cero) — notificar ahí generaba un loop: la notificación
 * disparaba un nuevo intento de RESUME, que volvía a fallar y a deshacerse,
 * volviendo a notificar.
 */
static bool km_eliminar_segmento_interno(t_km_state* state, int pid, uint32_t id_seg) {
    char* key_pid = string_from_format("%d", pid);
    char* key_seg = string_from_format("%u", id_seg);
    bool eliminado = false;

    pthread_mutex_lock(&state->mutex);

    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    if (proceso) {
        t_km_segmento* seg = dictionary_remove(proceso->segmentos, key_seg);
        if (seg) {
            for (int i = 0; i < list_size(state->segmentos_globales); i++) {
                if (list_get(state->segmentos_globales, i) == seg) {
                    list_remove(state->segmentos_globales, i);
                    break;
                }
            }
            free(seg);
            eliminado = true;
            log_info(state->logger, "## PID: %d - Segmento Eliminado %u", pid, id_seg);
        }
    }

    pthread_mutex_unlock(&state->mutex);
    free(key_pid); free(key_seg);
    return eliminado;
}

void km_eliminar_segmento(t_km_state* state, int pid, uint32_t id_seg) {
    bool eliminado = km_eliminar_segmento_interno(state, pid, id_seg);

    // Liberar memoria puede permitir des-suspender procesos que estaban
    // esperando espacio (ver Planificación de Mediano Plazo).
    if (eliminado) km_notificar_memoria_disponible(state);
}

// Mueve todos los segmentos al inicio del espacio. Los CPUs ya fueron desalojados.
void km_compactar(t_km_state* state) {
    log_info(state->logger, "## Inicio de compactación");
    uint32_t cursor = 0;

    pthread_mutex_lock(&state->mutex);
    int n = list_size(state->segmentos_globales);
    pthread_mutex_unlock(&state->mutex);

    for (int i = 0; i < n; i++) {
        pthread_mutex_lock(&state->mutex);
        t_km_segmento* seg = list_get(state->segmentos_globales, i);
        uint32_t base_actual = seg->base;
        uint32_t limite      = seg->limite;
        int pid_seg          = seg->pid;
        pthread_mutex_unlock(&state->mutex);

        if (base_actual != cursor) {
            uint8_t* buffer = malloc(limite);
            km_leer_fisico(state,  pid_seg, base_actual, limite, buffer);
            km_escribir_fisico(state, pid_seg, cursor, limite, buffer);
            free(buffer);

            pthread_mutex_lock(&state->mutex);
            seg->base = cursor;
            pthread_mutex_unlock(&state->mutex);
        }

        cursor += limite;
    }

    usleep((useconds_t) state->compaction_delay_ms * 1000);
    log_info(state->logger, "## Fin de compactación");

    // La compactación puede dejar huecos contiguos utilizables por procesos
    // suspendidos que antes no entraban.
    km_notificar_memoria_disponible(state);
}

// ============================================================
// SWAP: conexión, cola de trabajos y reserva de bloques
// ============================================================

// Mismo patrón que t_km_stick_job, para lectura/escritura de un bloque de SWAP.
typedef struct {
    bool     escritura;
    uint32_t numero_bloque;
    uint8_t* buffer;
    bool     ok;
    bool     listo;
    pthread_mutex_t mutex;
    pthread_cond_t  cond;
} t_km_swap_job;

static bool km_swap_ejecutar_trabajo(t_km_swap* swap, bool escritura,
                                      uint32_t numero_bloque, uint8_t* buffer) {
    t_km_swap_job job;
    job.escritura     = escritura;
    job.numero_bloque = numero_bloque;
    job.buffer        = buffer;
    job.ok            = false;
    job.listo         = false;
    pthread_mutex_init(&job.mutex, NULL);
    pthread_cond_init(&job.cond, NULL);

    pthread_mutex_lock(&swap->mutex_trabajos);
    if (!swap->conectado) {
        pthread_mutex_unlock(&swap->mutex_trabajos);
        pthread_mutex_destroy(&job.mutex);
        pthread_cond_destroy(&job.cond);
        return false;
    }
    queue_push(swap->trabajos, &job);
    pthread_cond_signal(&swap->cond_trabajo);
    pthread_mutex_unlock(&swap->mutex_trabajos);

    pthread_mutex_lock(&job.mutex);
    while (!job.listo) pthread_cond_wait(&job.cond, &job.mutex);
    bool ok = job.ok;
    pthread_mutex_unlock(&job.mutex);

    pthread_mutex_destroy(&job.mutex);
    pthread_cond_destroy(&job.cond);
    return ok;
}

static bool km_swap_leer_bloque(t_km_state* state, uint32_t numero_bloque, uint8_t* buffer) {
    if (!state->swap) return false;
    return km_swap_ejecutar_trabajo(state->swap, false, numero_bloque, buffer);
}

static bool km_swap_escribir_bloque(t_km_state* state, uint32_t numero_bloque, uint8_t* buffer) {
    if (!state->swap) return false;
    return km_swap_ejecutar_trabajo(state->swap, true, numero_bloque, buffer);
}

// Busca y reserva el primer bloque libre. Devuelve -1 si no hay ninguno.
// Debe llamarse CON state->mutex tomado.
static int32_t km_swap_reservar_bloque(t_km_state* state) {
    t_km_swap* swap = state->swap;
    for (uint32_t i = 0; i < swap->num_bloques; i++) {
        if (!swap->bloques_ocupados[i]) {
            swap->bloques_ocupados[i] = true;
            return (int32_t) i;
        }
    }
    return -1;
}

// Debe llamarse CON state->mutex tomado.
static void km_swap_liberar_bloque(t_km_state* state, int32_t numero_bloque) {
    state->swap->bloques_ocupados[numero_bloque] = false;
}

void km_conectar_swap(t_km_state* state, int fd, uint32_t block_size, uint32_t total_size) {
    t_km_swap* swap = malloc(sizeof(t_km_swap));
    swap->fd          = fd;
    swap->block_size  = block_size;
    swap->total_size  = total_size;
    swap->num_bloques = total_size / block_size;
    swap->bloques_ocupados = calloc(swap->num_bloques, sizeof(bool));
    swap->trabajos    = queue_create();
    swap->conectado   = true;
    pthread_mutex_init(&swap->mutex_trabajos, NULL);
    pthread_cond_init(&swap->cond_trabajo, NULL);

    pthread_mutex_lock(&state->mutex);
    state->swap = swap;
    pthread_mutex_unlock(&state->mutex);

    log_info(state->logger, "## Conectado a SWAP - %u bloques de %u bytes",
             swap->num_bloques, block_size);
}

// ============================================================
// Suspensión / des-suspensión de procesos
// ============================================================

bool km_suspender_proceso(t_km_state* state, int pid) {
    char* key_pid = string_from_format("%d", pid);
    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    free(key_pid);

    if (!proceso || proceso->suspendido || !state->swap) {
        pthread_mutex_unlock(&state->mutex);
        return false;
    }

    t_list* ids_seg = dictionary_keys(proceso->segmentos);
    int n_segs = list_size(ids_seg);

    // Copiamos base/limite ahora: una vez que empecemos a liberar segmentos
    // para pasarlos a SWAP, el resto de la tabla puede seguir cambiando.
    t_km_segmento** segs = malloc(n_segs * sizeof(t_km_segmento*));
    for (int i = 0; i < n_segs; i++)
        segs[i] = dictionary_get(proceso->segmentos, list_get(ids_seg, i));

    uint32_t block_size = state->swap->block_size;

    for (int i = 0; i < n_segs; i++) {
        t_km_segmento* seg = segs[i];
        uint32_t n_bloques = (seg->limite + block_size - 1) / block_size;
        t_list* bloques = list_create();

        bool ok = true;
        for (uint32_t b = 0; b < n_bloques; b++) {
            int32_t bloque = km_swap_reservar_bloque(state);
            if (bloque == -1) { ok = false; break; }
            int* p = malloc(sizeof(int));
            *p = bloque;
            list_add(bloques, p);
        }

        if (!ok) {
            // No hay bloques de SWAP suficientes: liberamos lo reservado en
            // este intento y abortamos toda la suspensión sin tocar nada más.
            for (int j = 0; j < list_size(bloques); j++)
                km_swap_liberar_bloque(state, *(int*) list_get(bloques, j));
            list_destroy_and_destroy_elements(bloques, free);
            for (int j = 0; j < i; j++) {
                char* seg_key = string_from_format("%u", segs[j]->id_segmento);
                t_km_segmento_suspendido* ss =
                    dictionary_remove(proceso->segmentos_suspendidos, seg_key);
                free(seg_key);
                if (ss) {
                    for (int k = 0; k < list_size(ss->bloques); k++)
                        km_swap_liberar_bloque(state, *(int*) list_get(ss->bloques, k));
                    destruir_segmento_suspendido(ss);
                }
            }
            free(segs);
            list_destroy(ids_seg);
            pthread_mutex_unlock(&state->mutex);
            log_warning(state->logger, "PID: %d - No hay suficiente SWAP para suspenderlo", pid);
            return false;
        }

        t_km_segmento_suspendido* ss = malloc(sizeof(t_km_segmento_suspendido));
        ss->tamanio = seg->limite;
        ss->bloques = bloques;

        char* seg_key = string_from_format("%u", seg->id_segmento);
        dictionary_put(proceso->segmentos_suspendidos, seg_key, ss);
        free(seg_key);
    }

    free(segs);
    list_destroy(ids_seg);
    proceso->suspendido = true;
    pthread_mutex_unlock(&state->mutex);

    // Con la reserva de bloques hecha (y el proceso ya marcado como
    // suspendido), copiamos los datos reales: leemos cada segmento del stick
    // y lo volcamos a sus bloques, y recién ahí liberamos la memoria principal.
    t_list* ids_susp = dictionary_keys(proceso->segmentos_suspendidos);
    for (int i = 0; i < list_size(ids_susp); i++) {
        char* seg_key = list_get(ids_susp, i);
        uint32_t id_seg = (uint32_t) atoi(seg_key);
        t_km_segmento_suspendido* ss = dictionary_get(proceso->segmentos_suspendidos, seg_key);

        pthread_mutex_lock(&state->mutex);
        t_km_segmento* seg_vivo = dictionary_get(proceso->segmentos, seg_key);
        uint32_t base = seg_vivo->base;
        pthread_mutex_unlock(&state->mutex);

        uint8_t* datos = malloc(list_size(ss->bloques) * block_size);
        km_leer_fisico(state, pid, base, ss->tamanio, datos);

        for (int b = 0; b < list_size(ss->bloques); b++) {
            int numero_bloque = *(int*) list_get(ss->bloques, b);
            km_swap_escribir_bloque(state, (uint32_t) numero_bloque, datos + (uint32_t) b * block_size);
        }
        free(datos);

        km_eliminar_segmento(state, pid, id_seg);
    }
    list_destroy(ids_susp);

    log_info(state->logger, "## PID: %d - Proceso Suspendido", pid);
    return true;
}

bool km_desuspender_proceso(t_km_state* state, int pid) {
    char* key_pid = string_from_format("%d", pid);
    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key_pid);
    free(key_pid);

    if (!proceso || !proceso->suspendido) {
        pthread_mutex_unlock(&state->mutex);
        return false;
    }
    pthread_mutex_unlock(&state->mutex);

    t_list* ids_susp = dictionary_keys(proceso->segmentos_suspendidos);
    int n = list_size(ids_susp);
    t_list* creados = list_create(); // ids (uint32_t*) recreados en este intento

    bool ok = true;
    for (int i = 0; i < n && ok; i++) {
        char* seg_key = list_get(ids_susp, i);
        uint32_t id_seg = (uint32_t) atoi(seg_key);
        t_km_segmento_suspendido* ss = dictionary_get(proceso->segmentos_suspendidos, seg_key);

        km_resultado res = km_crear_segmento(state, pid, id_seg, ss->tamanio);
        if (res != KM_RESULTADO_OK) {
            ok = false;
            break;
        }
        uint32_t* p = malloc(sizeof(uint32_t));
        *p = id_seg;
        list_add(creados, p);
    }

    if (!ok) {
        // No entraban todos ahora (o hubiera hecho falta compactar, algo que
        // la des-suspensión no debe disparar): deshacemos lo creado en este
        // intento y el proceso sigue SUSP.READY para probar más adelante.
        // Usamos la versión interna (sin notificar): el neto de crear-y-
        // deshacer en el mismo intento es cero memoria liberada de verdad,
        // y notificar acá generaba un loop de reintentos (ver
        // km_eliminar_segmento_interno).
        for (int i = 0; i < list_size(creados); i++)
            km_eliminar_segmento_interno(state, pid, *(uint32_t*) list_get(creados, i));
        list_destroy_and_destroy_elements(creados, free);
        list_destroy(ids_susp);
        return false;
    }
    list_destroy_and_destroy_elements(creados, free);

    // Todos los segmentos tienen lugar: restauramos los datos desde SWAP y
    // liberamos los bloques usados.
    uint32_t block_size = state->swap->block_size;
    for (int i = 0; i < n; i++) {
        char* seg_key = list_get(ids_susp, i);
        uint32_t id_seg = (uint32_t) atoi(seg_key);
        t_km_segmento_suspendido* ss = dictionary_get(proceso->segmentos_suspendidos, seg_key);

        pthread_mutex_lock(&state->mutex);
        t_km_segmento* seg_vivo = dictionary_get(proceso->segmentos, seg_key);
        uint32_t base = seg_vivo->base;
        pthread_mutex_unlock(&state->mutex);

        uint8_t* datos = malloc(list_size(ss->bloques) * block_size);
        for (int b = 0; b < list_size(ss->bloques); b++) {
            int numero_bloque = *(int*) list_get(ss->bloques, b);
            km_swap_leer_bloque(state, (uint32_t) numero_bloque, datos + (uint32_t) b * block_size);
        }
        km_escribir_fisico(state, pid, base, ss->tamanio, datos);
        free(datos);

        pthread_mutex_lock(&state->mutex);
        for (int b = 0; b < list_size(ss->bloques); b++)
            km_swap_liberar_bloque(state, *(int*) list_get(ss->bloques, b));
        pthread_mutex_unlock(&state->mutex);

        dictionary_remove(proceso->segmentos_suspendidos, seg_key);
        destruir_segmento_suspendido(ss);
        (void) id_seg;
    }
    list_destroy(ids_susp);

    pthread_mutex_lock(&state->mutex);
    proceso->suspendido = false;
    pthread_mutex_unlock(&state->mutex);

    log_info(state->logger, "## PID: %d - Proceso Des-suspendido", pid);
    return true;
}

// ============================================================
// Handlers de protocolo: atender_stick
// ============================================================

// Obtiene la IP de origen de una conexión ya establecida (para poder pasársela
// después a las CPUs, que necesitan conectarse directo al Memory Stick).
static void km_obtener_ip_peer(int fd, char* ip_out, size_t ip_out_size) {
    struct sockaddr_storage addr;
    socklen_t addr_len = sizeof(addr);
    ip_out[0] = '\0';

    if (getpeername(fd, (struct sockaddr*) &addr, &addr_len) != 0) return;

    if (addr.ss_family == AF_INET) {
        inet_ntop(AF_INET, &((struct sockaddr_in*) &addr)->sin_addr, ip_out, ip_out_size);
    } else if (addr.ss_family == AF_INET6) {
        inet_ntop(AF_INET6, &((struct sockaddr_in6*) &addr)->sin6_addr, ip_out, ip_out_size);
    }
}

// Ejecuta un trabajo de lectura/escritura sobre el fd propio del stick.
// Devuelve false si el send()/recv() falló (indicio de desconexión).
static bool km_stick_procesar_trabajo(int fd, t_km_stick_job* job) {
    if (job->escritura) {
        op_code op = MS_WRITE;
        if (send(fd, &op, sizeof(op_code), 0) <= 0) return false;
        if (send(fd, &job->offset_local, sizeof(uint32_t), 0) <= 0) return false;
        if (send(fd, &job->tamanio, sizeof(uint32_t), 0) <= 0) return false;
        if (send(fd, job->buffer, job->tamanio, 0) <= 0) return false;

        op_code ack;
        if (recv(fd, &ack, sizeof(op_code), MSG_WAITALL) != sizeof(op_code)) return false;
    } else {
        op_code op = MS_READ;
        if (send(fd, &op, sizeof(op_code), 0) <= 0) return false;
        if (send(fd, &job->offset_local, sizeof(uint32_t), 0) <= 0) return false;
        if (send(fd, &job->tamanio, sizeof(uint32_t), 0) <= 0) return false;
        if (recv(fd, job->buffer, job->tamanio, MSG_WAITALL) != (ssize_t) job->tamanio) return false;
    }
    return true;
}

// Marca como desconectado el stick: cualquier trabajo que ya estuviera
// encolado (o llegue a encolarse tarde) se libera con ok=false en lugar de
// dejar a su hilo bloqueado esperando una respuesta que nunca va a llegar.
static void km_stick_marcar_desconectado(t_km_stick* stick) {
    pthread_mutex_lock(&stick->mutex_trabajos);
    stick->conectado = false;
    while (!queue_is_empty(stick->trabajos)) {
        t_km_stick_job* job = queue_pop(stick->trabajos);
        pthread_mutex_lock(&job->mutex);
        job->ok = false;
        job->listo = true;
        pthread_cond_signal(&job->cond);
        pthread_mutex_unlock(&job->mutex);
    }
    pthread_mutex_unlock(&stick->mutex_trabajos);
}

static void atender_stick(int fd, t_km_state* state, t_log* logger) {
    int cod = recibir_operacion(fd);
    if (cod != MS_INFORM_SIZE) {
        log_error(logger, "Memory Stick: primer mensaje no es MS_INFORM_SIZE");
        liberar_conexion(fd);
        return;
    }

    uint32_t tamanio;
    recv(fd, &tamanio, sizeof(uint32_t), MSG_WAITALL);
    uint32_t puerto_escucha;
    recv(fd, &puerto_escucha, sizeof(uint32_t), MSG_WAITALL);

    char ip[46];
    km_obtener_ip_peer(fd, ip, sizeof(ip));
    if (ip[0] == '\0') snprintf(ip, sizeof(ip), "127.0.0.1");

    t_km_stick* stick = km_agregar_stick(state, fd, tamanio, ip, puerto_escucha);
    km_notificar_memoria_disponible(state);

    // Este hilo es el único que toca fd de acá en más: procesa los trabajos
    // que encolen otros hilos (compactación, STDIN/STDOUT, swap) y, cuando no
    // hay ninguno, se fija cada 200ms con un peek no bloqueante si el stick
    // se desconectó sin avisar (p.ej. lo mataron), ya que en ese caso sólo se
    // cierra la escritura del otro lado y no siempre se puede confiar en
    // recibir un HUP.
    bool vivo = true;
    while (vivo) {
        pthread_mutex_lock(&stick->mutex_trabajos);
        while (queue_is_empty(stick->trabajos)) {
            struct timespec limite;
            clock_gettime(CLOCK_REALTIME, &limite);
            limite.tv_nsec += 200 * 1000000L;
            if (limite.tv_nsec >= 1000000000L) {
                limite.tv_sec  += 1;
                limite.tv_nsec -= 1000000000L;
            }
            int rc = pthread_cond_timedwait(&stick->cond_trabajo, &stick->mutex_trabajos, &limite);
            if (rc == ETIMEDOUT) {
                pthread_mutex_unlock(&stick->mutex_trabajos);
                char probe;
                ssize_t n = recv(fd, &probe, 1, MSG_PEEK | MSG_DONTWAIT);
                if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
                    vivo = false;
                }
                pthread_mutex_lock(&stick->mutex_trabajos);
                if (!vivo) break;
            }
        }
        pthread_mutex_unlock(&stick->mutex_trabajos);
        if (!vivo) break;

        pthread_mutex_lock(&stick->mutex_trabajos);
        t_km_stick_job* job = queue_is_empty(stick->trabajos) ? NULL : queue_pop(stick->trabajos);
        pthread_mutex_unlock(&stick->mutex_trabajos);
        if (!job) continue;

        bool ok = km_stick_procesar_trabajo(fd, job);

        pthread_mutex_lock(&job->mutex);
        job->ok = ok;
        job->listo = true;
        pthread_cond_signal(&job->cond);
        pthread_mutex_unlock(&job->mutex);

        if (!ok) { vivo = false; break; }
    }

    km_stick_marcar_desconectado(stick);
    log_warning(logger, "## Memory Stick desconectado - memoria corrupta");
    km_notificar_memoria_corrupta(state);
    liberar_conexion(fd);
}

// Marca el SWAP como desconectado; cualquier trabajo encolado (o que llegue
// tarde) se libera con ok=false para no dejar threads bloqueados.
static void km_swap_marcar_desconectado(t_km_swap* swap) {
    pthread_mutex_lock(&swap->mutex_trabajos);
    swap->conectado = false;
    while (!queue_is_empty(swap->trabajos)) {
        t_km_swap_job* job = queue_pop(swap->trabajos);
        pthread_mutex_lock(&job->mutex);
        job->ok = false;
        job->listo = true;
        pthread_cond_signal(&job->cond);
        pthread_mutex_unlock(&job->mutex);
    }
    pthread_mutex_unlock(&swap->mutex_trabajos);
}

// Único hilo dueño del fd de SWAP: mismo patrón que atender_stick, pero acá
// la desconexión de SWAP no implica corrupción de memoria (el enunciado sólo
// define ese motivo de BSOD para Memory Stick), así que simplemente se loguea
// y las próximas suspensiones/des-suspensiones van a fallar limpio.
static void atender_swap(int fd, t_km_state* state, t_log* logger) {
    int cod = recibir_operacion(fd);
    if (cod != SWAP_INFORM) {
        log_error(logger, "SWAP: primer mensaje no es SWAP_INFORM");
        liberar_conexion(fd);
        return;
    }

    uint32_t block_size, total_size;
    recv(fd, &block_size, sizeof(uint32_t), MSG_WAITALL);
    recv(fd, &total_size, sizeof(uint32_t), MSG_WAITALL);

    km_conectar_swap(state, fd, block_size, total_size);
    t_km_swap* swap = state->swap;

    while (1) {
        pthread_mutex_lock(&swap->mutex_trabajos);
        while (queue_is_empty(swap->trabajos))
            pthread_cond_wait(&swap->cond_trabajo, &swap->mutex_trabajos);
        t_km_swap_job* job = queue_pop(swap->trabajos);
        pthread_mutex_unlock(&swap->mutex_trabajos);

        bool ok;
        if (job->escritura) {
            op_code op = SWAP_WRITE;
            ok = send(fd, &op, sizeof(op_code), 0) > 0
              && send(fd, &job->numero_bloque, sizeof(uint32_t), 0) > 0
              && send(fd, job->buffer, swap->block_size, 0) > 0;
            if (ok) {
                op_code ack;
                ok = recv(fd, &ack, sizeof(op_code), MSG_WAITALL) == sizeof(op_code);
            }
        } else {
            op_code op = SWAP_READ;
            ok = send(fd, &op, sizeof(op_code), 0) > 0
              && send(fd, &job->numero_bloque, sizeof(uint32_t), 0) > 0;
            if (ok) {
                ok = recv(fd, job->buffer, swap->block_size, MSG_WAITALL) == (ssize_t) swap->block_size;
            }
        }

        pthread_mutex_lock(&job->mutex);
        job->ok = ok;
        job->listo = true;
        pthread_cond_signal(&job->cond);
        pthread_mutex_unlock(&job->mutex);

        if (!ok) break;
    }

    km_swap_marcar_desconectado(swap);
    log_error(logger, "SWAP se desconectó. La suspensión de procesos dejará de funcionar.");
    liberar_conexion(fd);
}

// ============================================================
// Handlers de protocolo: operaciones de memoria (CPU y Scheduler)
// ============================================================

static void manejar_km_crear_proceso(int fd, t_km_state* state, t_log* logger) {
    int pid;
    uint32_t path_size;
    if (recv(fd, &pid,       sizeof(int),      MSG_WAITALL) != sizeof(int))      return;
    if (recv(fd, &path_size, sizeof(uint32_t), MSG_WAITALL) != sizeof(uint32_t)) return;

    char* path = NULL;
    if (path_size > 0) {
        path = malloc(path_size + 1);
        if (!path) return;
        if ((uint32_t) recv(fd, path, path_size, MSG_WAITALL) != path_size) {
            free(path);
            return;
        }
        path[path_size] = '\0';
    }

    km_crear_proceso(state, pid, path ? path : "");
    free(path);
}

static void manejar_km_fetch(int fd, t_km_state* state, t_log* logger) {
    t_cpu_fetch_request req;
    if (recv(fd, &req, sizeof(t_cpu_fetch_request), MSG_WAITALL) != sizeof(t_cpu_fetch_request)) return;

    usleep((useconds_t) state->instruction_delay_ms * 1000);

    char* instruccion = km_obtener_instruccion(state, req.pid, req.pc);

    log_info(logger, "## PID: %d - Obtener instrucción: %u - Instrucción: %s",
             req.pid, req.pc, instruccion ? instruccion : "");

    t_cpu_fetch_response resp = {
        .tamanio_instruccion = instruccion ? (uint32_t) strlen(instruccion) : 0
    };

    op_code cod_resp = KM_FETCH;
    send(fd, &cod_resp, sizeof(op_code), 0);
    send(fd, &resp, sizeof(t_cpu_fetch_response), 0);
    if (resp.tamanio_instruccion > 0)
        send(fd, instruccion, resp.tamanio_instruccion, 0);

    free(instruccion);
}

static void manejar_km_get_context(int fd, t_km_state* state) {
    int pid;
    if (!km_recibir_get_context_request(fd, &pid)) return;

    char* key = string_from_format("%d", pid);
    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key);
    free(key);

    if (!proceso) {
        // El proceso ya no existe (terminó por otro camino mientras esto
        // viajaba). Si simplemente no respondemos, la CPU que lo pidió queda
        // bloqueada para siempre esperando una respuesta que nunca llega.
        // Contestamos con un contexto vacío para que pueda desbloquearse.
        pthread_mutex_unlock(&state->mutex);
        log_warning(state->logger, "PID: %d - Pidieron contexto de un proceso inexistente", pid);
        t_km_context_body vacio;
        memset(&vacio, 0, sizeof(vacio));
        km_enviar_context_response_con_segmentos(fd, &vacio, NULL, 0);
        return;
    }

    t_km_context_body registros = proceso->registros;

    // Armar array de descriptores de segmentos
    int n_segs = dictionary_size(proceso->segmentos);
    t_km_segment_descriptor* descs = NULL;
    int idx = 0;

    if (n_segs > 0) {
        descs = malloc(n_segs * sizeof(t_km_segment_descriptor));
        t_list* keys_seg = dictionary_keys(proceso->segmentos);
        int n_keys = list_size(keys_seg);
        for (int i = 0; i < n_keys; i++) {
            char* key = list_get(keys_seg, i);
            t_km_segmento* seg = dictionary_get(proceso->segmentos, key);
            if (seg) {
                descs[idx].id_segmento = seg->id_segmento;
                descs[idx].base        = seg->base;
                descs[idx].limite      = seg->limite;
                idx++;
            }
        }
        list_destroy(keys_seg);
    }

    pthread_mutex_unlock(&state->mutex);

    km_enviar_context_response_con_segmentos(fd, &registros, descs, (uint32_t) idx);
    free(descs);
}

static void manejar_km_set_context(int fd, t_km_state* state) {
    int pid;
    t_km_context_body ctx;
    if (!km_recibir_set_context_request(fd, &pid, &ctx)) return;

    char* key = string_from_format("%d", pid);
    pthread_mutex_lock(&state->mutex);
    t_km_proceso* proceso = dictionary_get(state->procesos_por_pid, key);
    if (proceso) proceso->registros = ctx;
    pthread_mutex_unlock(&state->mutex);
    free(key);

    op_code ack = KM_SET_CONTEXT;
    send(fd, &ack, sizeof(op_code), 0);
}

// Parsea "addr tamanio" del detalle de una operación READ/WRITE
static bool parsear_addr_tamanio(const char* detalle, uint32_t* addr, uint32_t* tam) {
    return sscanf(detalle, "%u %u", addr, tam) == 2;
}

// Handler para KM_MEM_REQUEST. Sólo lo usa el Scheduler (MEM_ALLOC/MEM_FREE/FINISH/READ/WRITE
// como intermediario de STDIN/STDOUT); la CPU ya no pasa por acá para leer/escribir memoria,
// se conecta directo a los Memory Sticks (ver KM_GET_STICKS).
static void manejar_km_mem_request(int fd, t_km_state* state, t_log* logger) {
    t_cpu_mem_request_header header;
    if (recv(fd, &header, sizeof(t_cpu_mem_request_header), MSG_WAITALL)
            != sizeof(t_cpu_mem_request_header)) return;

    char* operacion = NULL;
    char* detalle   = NULL;

    if (header.operacion_size > 0) {
        operacion = malloc(header.operacion_size + 1);
        recv(fd, operacion, header.operacion_size, MSG_WAITALL);
        operacion[header.operacion_size] = '\0';
    }
    if (header.detalle_size > 0) {
        detalle = malloc(header.detalle_size + 1);
        recv(fd, detalle, header.detalle_size, MSG_WAITALL);
        detalle[header.detalle_size] = '\0';
    }

    int pid = header.pid;

    // --- MEM_ALLOC ---
    if (operacion && strcmp(operacion, "MEM_ALLOC") == 0) {
        uint32_t id_seg = 0, tam_seg = 0;
        if (detalle) sscanf(detalle, "%u %u", &id_seg, &tam_seg);

        km_resultado res = km_crear_segmento(state, pid, id_seg, tam_seg);

        if (res == KM_RESULTADO_NECESITA_COMPACTAR) {
            // Pedir al Scheduler que desaloje CPUs, luego compactar
            op_code req = KM_COMPACTION_REQUEST;
            send(fd, &req, sizeof(op_code), 0);
            int ack = recibir_operacion(fd);  // Scheduler responde con KM_COMPACTION_REQUEST
            if (ack == KM_COMPACTION_REQUEST) {
                km_compactar(state);
                op_code done = KM_COMPACTION_DONE;
                send(fd, &done, sizeof(op_code), 0);
                res = km_crear_segmento(state, pid, id_seg, tam_seg);
            } else {
                res = KM_RESULTADO_ERROR;
            }
        }

        /*
         * Antes acá siempre se mandaba PAQUETE, incluso cuando res quedaba
         * en KM_RESULTADO_SIN_MEMORIA (ni compactando entraba el pedido):
         * el Scheduler no tenía forma de distinguir un MEM_ALLOC exitoso
         * de uno fallido, así que dejaba seguir al proceso como si el
         * segmento existiera. Ahora se manda una respuesta distinta para
         * que el Scheduler pueda bloquear al proceso y reintentar más
         * tarde en vez de darlo por hecho.
         */
        op_code resp = (res == KM_RESULTADO_OK) ? PAQUETE : KM_MEM_SIN_MEMORIA;
        send(fd, &resp, sizeof(op_code), 0);

    // --- MEM_FREE ---
    } else if (operacion && strcmp(operacion, "MEM_FREE") == 0) {
        uint32_t id_seg = 0;
        if (detalle) sscanf(detalle, "%u", &id_seg);
        km_eliminar_segmento(state, pid, id_seg);
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);

    /*
     * MEM_FREE_INTERNO: igual que MEM_FREE pero sin notificar "memoria
     * disponible". La usa el Scheduler para deshacer, dentro del mismo
     * intento, el segmento que creó al intentar completar un MEM_ALLOC
     * pendiente cuando el RESUME del resto de los segmentos suspendidos no
     * entra junto (ver scheduler_intentar_completar_mem_allocs_pendientes).
     * El neto contra el estado previo al intento es cero memoria liberada de
     * verdad; usar el MEM_FREE público ahí generaba el mismo loop de
     * reintentos que ya se corrigió del lado de km_desuspender_proceso.
     */
    } else if (operacion && strcmp(operacion, "MEM_FREE_INTERNO") == 0) {
        uint32_t id_seg = 0;
        if (detalle) sscanf(detalle, "%u", &id_seg);
        km_eliminar_segmento_interno(state, pid, id_seg);
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);

    // --- FINISH ---
    } else if (operacion && strcmp(operacion, "FINISH") == 0) {
        km_finalizar_proceso(state, pid);
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);

    // --- SUSPEND (mediano plazo: BLOCK -> SUSP.BLOCK) ---
    } else if (operacion && strcmp(operacion, "SUSPEND") == 0) {
        uint8_t exito = km_suspender_proceso(state, pid) ? 1 : 0;
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);
        send(fd, &exito, sizeof(uint8_t), 0);

    // --- RESUME (mediano plazo: SUSP.READY -> READY) ---
    } else if (operacion && strcmp(operacion, "RESUME") == 0) {
        uint8_t exito = km_desuspender_proceso(state, pid) ? 1 : 0;
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);
        send(fd, &exito, sizeof(uint8_t), 0);

    // --- MEM_CABE (peek no mutante para SUSP.BLOCK -> SUSP.READY con MEM_ALLOC pendiente) ---
    } else if (operacion && strcmp(operacion, "MEM_CABE") == 0) {
        uint32_t tam_seg = 0;
        if (detalle) sscanf(detalle, "%u", &tam_seg);
        uint8_t cabe = km_verificar_cabe(state, tam_seg) ? 1 : 0;
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);
        send(fd, &cabe, sizeof(uint8_t), 0);

    // --- READ (física si CPU, lógica si Scheduler) ---
    } else if (operacion && strcmp(operacion, "READ") == 0) {
        uint32_t addr = 0, tam = 0;
        if (!detalle || !parsear_addr_tamanio(detalle, &addr, &tam)) {
            op_code ack = PAQUETE;
            send(fd, &ack, sizeof(op_code), 0);
            goto cleanup;
        }

        uint8_t* buffer = malloc(tam);
        bool ok = km_leer_logico(state, pid, addr, tam, buffer);

        op_code resp_cod = KM_MEM_REQUEST;
        send(fd, &resp_cod, sizeof(op_code), 0);
        send(fd, &tam, sizeof(uint32_t), 0);
        if (ok) send(fd, buffer, tam, 0);
        else    { uint8_t* zero = calloc(tam, 1); send(fd, zero, tam, 0); free(zero); }
        free(buffer);

    // --- WRITE (física si CPU, lógica si Scheduler) ---
    } else if (operacion && strcmp(operacion, "WRITE") == 0) {
        uint32_t addr = 0, tam = 0;
        if (!detalle || !parsear_addr_tamanio(detalle, &addr, &tam)) {
            op_code ack = PAQUETE;
            send(fd, &ack, sizeof(op_code), 0);
            goto cleanup;
        }

        uint8_t* data = malloc(tam);
        recv(fd, data, tam, MSG_WAITALL);

        km_escribir_logico(state, pid, addr, tam, data);
        free(data);

        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);

    } else {
        log_warning(logger, "PID: %d - Operación de memoria desconocida: %s", pid,
                    operacion ? operacion : "(null)");
        op_code ack = PAQUETE;
        send(fd, &ack, sizeof(op_code), 0);
    }

cleanup:
    free(operacion);
    free(detalle);
}

// Arma y envía la tabla de Memory Sticks conectados (dirección física global que
// atiende cada uno, más ip/puerto para que la CPU se conecte directo).
static void manejar_km_get_sticks(int fd, t_km_state* state) {
    pthread_mutex_lock(&state->mutex);
    int n = list_size(state->sticks);
    t_km_stick_info* infos = malloc(n * sizeof(t_km_stick_info));
    for (int i = 0; i < n; i++) {
        t_km_stick* s = list_get(state->sticks, i);
        infos[i].base_global = s->base_global;
        infos[i].tamanio     = s->tamanio;
        infos[i].puerto      = s->puerto;
        snprintf(infos[i].ip, sizeof(infos[i].ip), "%s", s->ip);
    }
    pthread_mutex_unlock(&state->mutex);

    km_enviar_sticks_info(fd, infos, (uint32_t) n);
    free(infos);
}

// ============================================================
// Dispatcher: loop de atención por tipo de módulo
// ============================================================

static void atender_cpu(int fd, t_km_state* state, t_log* logger) {
    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) break;

        switch ((op_code) cod) {
            case KM_FETCH:
                manejar_km_fetch(fd, state, logger);
                break;
            case KM_GET_CONTEXT:
                manejar_km_get_context(fd, state);
                break;
            case KM_SET_CONTEXT:
                manejar_km_set_context(fd, state);
                break;
            case KM_GET_STICKS:
                manejar_km_get_sticks(fd, state);
                break;
            default:
                log_warning(logger, "CPU - Operación desconocida: %d", cod);
                break;
        }
    }
}

static void atender_scheduler(int fd, t_km_state* state, t_log* logger) {
    pthread_mutex_lock(&state->mutex_scheduler);
    state->fd_scheduler = fd;
    pthread_mutex_unlock(&state->mutex_scheduler);

    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) break;

        switch ((op_code) cod) {
            case KM_CREAR_PROCESO:
                manejar_km_crear_proceso(fd, state, logger);
                break;
            case KM_MEM_REQUEST:
                manejar_km_mem_request(fd, state, logger);
                break;
            default:
                log_warning(logger, "Scheduler - Operación desconocida: %d", cod);
                break;
        }
    }

    pthread_mutex_lock(&state->mutex_scheduler);
    state->fd_scheduler = -1;
    pthread_mutex_unlock(&state->mutex_scheduler);
}

// Conexión exclusiva para empujarle al Scheduler KM_MEMORY_AVAILABLE/CORRUPTED.
// KM nunca espera nada del Scheduler acá: sólo guarda el fd para poder
// escribirle desde km_notificar_memoria_disponible/corrupta, y se queda
// esperando la desconexión para limpiar el estado.
static void atender_scheduler_notif(int fd, t_km_state* state, t_log* logger) {
    pthread_mutex_lock(&state->mutex_scheduler);
    state->fd_scheduler_notif = fd;
    pthread_mutex_unlock(&state->mutex_scheduler);

    log_debug(logger, "Canal de notificaciones del Scheduler conectado - FD: %d", fd);

    struct pollfd pfd = { .fd = fd, .events = 0 };
    poll(&pfd, 1, -1);

    pthread_mutex_lock(&state->mutex_scheduler);
    state->fd_scheduler_notif = -1;
    pthread_mutex_unlock(&state->mutex_scheduler);
}

void* atender_cliente_memory(void* args) {
    t_km_args* data = (t_km_args*) args;
    int fd          = data->fd_cliente;
    t_log* logger   = data->logger;
    t_km_state* state = data->state;
    free(args);

    int cod_op = recibir_operacion(fd);
    if (cod_op != HANDSHAKE) {
        log_error(logger, "Módulo sin handshake correcto");
        liberar_conexion(fd);
        return NULL;
    }

    char* id_modulo = recibir_mensaje(fd);
    if (!id_modulo) {
        liberar_conexion(fd);
        return NULL;
    }

    op_code resp_hs = HANDSHAKE;
    send(fd, &resp_hs, sizeof(op_code), 0);

    if (strncmp(id_modulo, "CPU", 3) == 0) {
        log_info(logger, "## CPU %s Conectada", id_modulo + 4);
        free(id_modulo);
        // Enviar configuración del sistema al CPU (una sola vez, antes del dispatch)
        op_code cfg_op = KM_CONFIG;
        send(fd, &cfg_op, sizeof(op_code), 0);
        send(fd, &state->segment_max_size, sizeof(uint32_t), 0);
        atender_cpu(fd, state, logger);

    } else if (strncmp(id_modulo, "STICK", 5) == 0) {
        free(id_modulo);
        atender_stick(fd, state, logger);
        return NULL;  // atender_stick ya llama liberar_conexion

    } else if (strcmp(id_modulo, "SWAP") == 0) {
        free(id_modulo);
        atender_swap(fd, state, logger);
        return NULL;  // atender_swap ya llama liberar_conexion

    } else if (strcmp(id_modulo, "SCHEDULER") == 0) {
        log_info(logger, "## Kernel Scheduler Conectado - FD del socket: %d", fd);
        free(id_modulo);
        atender_scheduler(fd, state, logger);

    } else if (strcmp(id_modulo, "SCHEDULER_NOTIF") == 0) {
        free(id_modulo);
        atender_scheduler_notif(fd, state, logger);

    } else {
        log_info(logger, "## Módulo desconocido: %s", id_modulo);
        free(id_modulo);
    }

    liberar_conexion(fd);
    return NULL;
}
