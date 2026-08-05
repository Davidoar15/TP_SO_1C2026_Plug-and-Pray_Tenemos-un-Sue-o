#include "scheduler.h"

// ============================================================
// Helpers básicos
// ============================================================

static char* clave_pid(int pid) {
    return string_from_format("%d", pid);
}

static void pcb_destroy(char* key, void* value) {
    (void) key;
    t_pcb* pcb = (t_pcb*) value;
    if (!pcb) return;
    free(pcb->path_instrucciones);
    free(pcb);
}

static void mutex_destroy(char* key, void* value) {
    (void) key;
    t_mutex_kernel* mx = (t_mutex_kernel*) value;
    if (!mx) return;
    while (!queue_is_empty(mx->bloqueados)) free(queue_pop(mx->bloqueados));
    queue_destroy(mx->bloqueados);
    free(mx->nombre);
    free(mx);
}

static void liberar_job(void* ptr) {
    t_io_job* job = (t_io_job*) ptr;
    if (!job) return;
    free(job->payload);
    free(job);
}

static t_pcb* scheduler_buscar_pcb(t_scheduler_state* s, int pid) {
    char* key = clave_pid(pid);
    t_pcb* pcb = dictionary_get(s->procesos_por_pid, key);
    free(key);
    return pcb;
}

static t_mutex_kernel* scheduler_buscar_mutex(t_scheduler_state* s, const char* nombre) {
    return dictionary_get(s->mutexes_por_nombre, (char*) nombre);
}

static const char* nombre_estado(t_proc_estado e) {
    switch (e) {
        case PROC_NEW:        return "NEW";
        case PROC_READY:      return "READY";
        case PROC_EXEC:       return "EXEC";
        case PROC_BLOCK:      return "BLOCK";
        case PROC_SUSP_BLOCK: return "SUSP. BLOCK";
        case PROC_SUSP_READY: return "SUSP. READY";
        case PROC_EXIT:       return "EXIT";
    }
    return "UNKNOWN";
}

static void scheduler_cambiar_estado(t_scheduler_state* s, int pid, t_proc_estado nuevo) {
    t_pcb* pcb = scheduler_buscar_pcb(s, pid);
    if (!pcb) return;
    t_proc_estado anterior = pcb->estado;
    pcb->estado = nuevo;
    log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
             pid, nombre_estado(anterior), nombre_estado(nuevo));
}

// ============================================================
// KM helpers — el caller debe tener mutex_km tomado
// ============================================================

/*
 * Envía KM_MEM_REQUEST con header + operacion + detalle a KM.
 * Este protocolo lo usa únicamente el Scheduler (MEM_ALLOC/MEM_FREE/FINISH,
 * y READ/WRITE lógico como intermediario de STDIN/STDOUT); la CPU se conecta
 * directo a los Memory Sticks para sus propias lecturas/escrituras.
 */
static bool km_enviar_request_interno(int fd_km, int pid,
                                       const char* op, const char* detalle) {
    uint32_t op_size  = op      ? (uint32_t)strlen(op)      : 0;
    uint32_t det_size = detalle ? (uint32_t)strlen(detalle) : 0;

    t_cpu_mem_request_header header = {
        .pid           = pid,
        .operacion_size = op_size,
        .detalle_size  = det_size
    };

    op_code cod = KM_MEM_REQUEST;
    if (!enviar_todo(fd_km, &cod,    sizeof(op_code)))      return false;
    if (!enviar_todo(fd_km, &header, sizeof(header)))        return false;
    if (op_size  > 0 && !enviar_todo(fd_km, op,      op_size))  return false;
    if (det_size > 0 && !enviar_todo(fd_km, detalle, det_size)) return false;
    return true;
}

/*
 * Lee tamanio bytes en dirección lógica dir_logica del proceso pid.
 * Usado por el Scheduler para STDOUT (leer datos de memoria antes de
 * enviárselos a la IO).
 */
static bool km_leer_logico_scheduler(t_scheduler_state* s, int pid,
                                      uint32_t dir_logica, uint32_t tamanio,
                                      uint8_t* buf) {
    char detalle[32];
    snprintf(detalle, sizeof(detalle), "%u %u", dir_logica, tamanio);

    if (!km_enviar_request_interno(s->fd_km, pid, "READ", detalle)) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp != KM_MEM_REQUEST) return false;

    uint32_t tam_resp;
    if (!recibir_todo(s->fd_km, &tam_resp, sizeof(uint32_t))) return false;
    return recibir_todo(s->fd_km, buf, tamanio);
}

/*
 * Escribe tamanio bytes en dirección lógica dir_logica del proceso pid.
 * Usado por el Scheduler para STDIN (escribir en memoria lo que ingresó el
 * usuario desde la IO).
 */
static bool km_escribir_logico_scheduler(t_scheduler_state* s, int pid,
                                          uint32_t dir_logica, uint32_t tamanio,
                                          const uint8_t* data) {
    char detalle[32];
    snprintf(detalle, sizeof(detalle), "%u %u", dir_logica, tamanio);

    if (!km_enviar_request_interno(s->fd_km, pid, "WRITE", detalle)) return false;
    if (!enviar_todo(s->fd_km, data, tamanio)) return false;

    int resp = recibir_operacion(s->fd_km);
    return resp == PAQUETE;
}

/*
 * Informa a KM que el proceso pid terminó (libera segmentos).
 * Se llama cuando el proceso pasa a EXIT.
 */
static void km_finish_proceso_scheduler(t_scheduler_state* s, int pid) {
    if (!km_enviar_request_interno(s->fd_km, pid, "FINISH", "")) return;
    // KM responde con PAQUETE; lo consumimos para no dejar la conexión sucia.
    recibir_operacion(s->fd_km);
}

// Forward-declaration necesaria para BSOD y compactación.
static bool scheduler_enviar_desalojo(int fd_cpu, int pid, const char* motivo);

// Forward-declaration: atender_notificaciones_km dispara la des-suspensión
// al recibir KM_MEMORY_AVAILABLE; la función vive más abajo, después de los
// helpers de SUSPEND/RESUME que necesita.
static void scheduler_intentar_desuspender_todos(t_scheduler_state* s);
static void scheduler_intentar_completar_mem_allocs_pendientes(t_scheduler_state* s);
static void scheduler_encolar_ready(t_scheduler_state* s, int pid);

/*
 * BSOD: mata todos los procesos y deshabilita el scheduler.
 * Envía EXIT desalojo a todos los CPUs activos.
 */
static void scheduler_bsod(t_scheduler_state* s) {
    log_error(s->logger, "## BSOD - Kernel Memory reportó memoria corrupta. Terminando.");

    pthread_mutex_lock(&s->mutex_global);
    s->activo = false;
    for (int i = 0; i < s->num_colas; i++) {
        while (!queue_is_empty(s->colas[i])) queue_pop(s->colas[i]);
    }
    pthread_cond_broadcast(&s->cv_ready);
    pthread_mutex_unlock(&s->mutex_global);

    pthread_mutex_lock(&s->mutex_cpus);
    for (int i = 0; i < list_size(s->cpus_activas); i++) {
        t_cpu_activa* cpu = list_get(s->cpus_activas, i);
        scheduler_enviar_desalojo(cpu->fd, cpu->pid, "EXIT");
    }
    pthread_mutex_unlock(&s->mutex_cpus);
}

void* atender_notificaciones_km(void* args) {
    t_atender_notif_km_args* data = (t_atender_notif_km_args*) args;
    int fd = data->fd_notif;
    t_scheduler_state* s = data->scheduler;
    t_log* logger = data->logger;
    free(args);

    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) {
            log_error(logger, "## Se perdió el canal de notificaciones con Kernel Memory");
            break;
        }

        switch ((op_code) cod) {
            case KM_MEMORY_CORRUPTED:
                scheduler_bsod(s);
                break;
            case KM_MEMORY_AVAILABLE:
                log_info(logger, "## Kernel Memory notificó memoria disponible");
                scheduler_intentar_desuspender_todos(s);
                scheduler_intentar_completar_mem_allocs_pendientes(s);
                break;
            default:
                log_warning(logger, "## Notificación desconocida de Kernel Memory: %d", cod);
                break;
        }
    }

    liberar_conexion(fd);
    return NULL;
}

typedef enum {
    KM_ALLOC_OK,
    KM_ALLOC_SIN_MEMORIA, // no entra ni compactando: hay que bloquear y reintentar más tarde
    KM_ALLOC_ERROR        // corrupción (scheduler_bsod ya actuó) u otro problema de protocolo
} t_km_alloc_resultado;

/*
 * MEM_ALLOC: le pide a KM que cree el segmento (id_seg, tam_seg) para pid.
 *
 * Si KM no tiene espacio responde KM_COMPACTION_REQUEST.  En ese caso:
 *  1. Enviamos FIN_QUANTUM a todos los CPUs activos (excepto fd_caller)
 *     para que salven contexto.
 *  2. ACKemos a KM con KM_COMPACTION_REQUEST.
 *  3. KM compacta y responde KM_COMPACTION_DONE + PAQUETE final.
 *
 * Si ni compactando entra (memoria realmente insuficiente), KM responde
 * KM_MEM_SIN_MEMORIA en vez de PAQUETE — quien llama es responsable de
 * bloquear al proceso y reintentar cuando se libere memoria.
 */
static t_km_alloc_resultado km_mem_alloc_scheduler(t_scheduler_state* s, int fd_caller,
                                                    int pid, uint32_t id_seg, uint32_t tam_seg) {
    char detalle[48];
    snprintf(detalle, sizeof(detalle), "%u %u", id_seg, tam_seg);

    if (!km_enviar_request_interno(s->fd_km, pid, "MEM_ALLOC", detalle)) return KM_ALLOC_ERROR;

    int resp = recibir_operacion(s->fd_km);

    if (resp == KM_MEMORY_CORRUPTED) {
        scheduler_bsod(s);
        return KM_ALLOC_ERROR;
    }

    if (resp == KM_COMPACTION_REQUEST) {
        log_info(s->logger, "## PID: %d - KM solicita compactación", pid);
        log_info(s->logger, "## Inicio de compactación");

        // Desalojar todos los CPUs activos (excepto el que hizo el MEM_ALLOC)
        pthread_mutex_lock(&s->mutex_cpus);
        for (int i = 0; i < list_size(s->cpus_activas); i++) {
            t_cpu_activa* cpu = list_get(s->cpus_activas, i);
            if (cpu->fd != fd_caller) {
                scheduler_enviar_desalojo(cpu->fd, cpu->pid, "COMPACTACION");
                log_info(s->logger, "## (%d) desalojado por compactación", cpu->pid);
            }
        }
        pthread_mutex_unlock(&s->mutex_cpus);

        // ACK a KM para que proceda
        op_code ack = KM_COMPACTION_REQUEST;
        if (!enviar_todo(s->fd_km, &ack, sizeof(op_code))) return KM_ALLOC_ERROR;

        // Esperar DONE
        int done = recibir_operacion(s->fd_km);
        if (done == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return KM_ALLOC_ERROR; }
        if (done != KM_COMPACTION_DONE)  return KM_ALLOC_ERROR;

        log_info(s->logger, "## Fin de compactación");

        // Respuesta final al MEM_ALLOC
        resp = recibir_operacion(s->fd_km);
        if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return KM_ALLOC_ERROR; }
    }

    if (resp == PAQUETE) return KM_ALLOC_OK;
    if (resp == KM_MEM_SIN_MEMORIA) return KM_ALLOC_SIN_MEMORIA;
    return KM_ALLOC_ERROR;
}

/*
 * MEM_FREE: le pide a KM que elimine el segmento id_seg del proceso pid.
 */
static bool km_mem_free_scheduler(t_scheduler_state* s, int pid, uint32_t id_seg) {
    char detalle[24];
    snprintf(detalle, sizeof(detalle), "%u", id_seg);

    if (!km_enviar_request_interno(s->fd_km, pid, "MEM_FREE", detalle)) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return false; }
    return resp == PAQUETE;
}

/*
 * MEM_FREE_INTERNO: variante de MEM_FREE que no dispara "memoria
 * disponible". La usa scheduler_intentar_completar_mem_allocs_pendientes
 * para deshacer, dentro del mismo intento, el segmento recién creado cuando
 * el RESUME del resto no entra junto — deshacer eso no libera memoria de
 * verdad (neto cero contra el estado previo al intento).
 */
static bool km_mem_free_interno_scheduler(t_scheduler_state* s, int pid, uint32_t id_seg) {
    char detalle[24];
    snprintf(detalle, sizeof(detalle), "%u", id_seg);

    if (!km_enviar_request_interno(s->fd_km, pid, "MEM_FREE_INTERNO", detalle)) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return false; }
    return resp == PAQUETE;
}

/*
 * SUSPEND/RESUME: le piden a KM que mueva los segmentos de un proceso a SWAP
 * (o los restaure). A diferencia de MEM_ALLOC/MEM_FREE, la respuesta trae un
 * byte extra de éxito: en SUSPEND, false = no había suficiente SWAP (el
 * proceso queda igual); en RESUME, false = no entran todos los segmentos
 * ahora mismo sin compactar (el proceso sigue suspendido, se reintenta luego).
 */
static bool km_suspender_proceso_scheduler(t_scheduler_state* s, int pid) {
    if (!km_enviar_request_interno(s->fd_km, pid, "SUSPEND", "")) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return false; }
    if (resp != PAQUETE) return false;

    uint8_t exito = 0;
    if (!recibir_todo(s->fd_km, &exito, sizeof(uint8_t))) return false;
    return exito != 0;
}

static bool km_desuspender_proceso_scheduler(t_scheduler_state* s, int pid) {
    if (!km_enviar_request_interno(s->fd_km, pid, "RESUME", "")) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return false; }
    if (resp != PAQUETE) return false;

    uint8_t exito = 0;
    if (!recibir_todo(s->fd_km, &exito, sizeof(uint8_t))) return false;
    return exito != 0;
}

/*
 * MEM_CABE: peek no mutante — ¿entraría este tamaño en Kernel Memory ahora
 * mismo (directo o compactando), sin crear nada? Se usa para decidir si un
 * MEM_ALLOC pendiente de un proceso SUSP.BLOCK ya puede pasar a SUSP.READY
 * sin reservarle memoria todavía.
 */
static bool km_mem_cabe_scheduler(t_scheduler_state* s, uint32_t tam_seg) {
    char detalle[16];
    snprintf(detalle, sizeof(detalle), "%u", tam_seg);

    if (!km_enviar_request_interno(s->fd_km, -1, "MEM_CABE", detalle)) return false;

    int resp = recibir_operacion(s->fd_km);
    if (resp == KM_MEMORY_CORRUPTED) { scheduler_bsod(s); return false; }
    if (resp != PAQUETE) return false;

    uint8_t cabe = 0;
    if (!recibir_todo(s->fd_km, &cabe, sizeof(uint8_t))) return false;
    return cabe != 0;
}

// ============================================================
// Des-suspensión (Planificación de Mediano Plazo)
// ============================================================

typedef struct {
    int pid;
    int prioridad;
    struct timespec desde;
} t_candidato_desuspension;

// Orden de evaluación: por prioridad (0 = más prioritario primero) y, entre
// procesos de igual prioridad, el que lleva más tiempo suspendido primero.
static int comparar_candidatos_desuspension(const void* a, const void* b) {
    const t_candidato_desuspension* ca = a;
    const t_candidato_desuspension* cb = b;
    if (ca->prioridad != cb->prioridad) return ca->prioridad - cb->prioridad;
    if (ca->desde.tv_sec  != cb->desde.tv_sec)  return (ca->desde.tv_sec  < cb->desde.tv_sec)  ? -1 : 1;
    if (ca->desde.tv_nsec != cb->desde.tv_nsec) return (ca->desde.tv_nsec < cb->desde.tv_nsec) ? -1 : 1;
    return 0;
}

/*
 * Se dispara cuando KM avisa que hay más memoria disponible (se liberó un
 * segmento, se conectó un stick nuevo, o terminó una compactación). Recorre
 * TODOS los procesos en SUSP.READY en orden de prioridad y va des-suspendiendo
 * a los que entren sin disparar una compactación; ante el primer éxito,
 * recalcula el orden desde cero (la memoria y la lista cambiaron) y sigue.
 * Si una pasada completa no logra des-suspender a nadie, corta hasta el
 * próximo aviso.
 */
static void scheduler_intentar_desuspender_todos(t_scheduler_state* s) {
    pthread_mutex_lock(&s->mutex_desuspension);

    bool progreso = true;
    while (progreso) {
        progreso = false;

        pthread_mutex_lock(&s->mutex_global);
        int n = list_size(s->suspendidos_ready);
        t_candidato_desuspension* candidatos = n > 0 ? malloc(n * sizeof(t_candidato_desuspension)) : NULL;
        for (int i = 0; i < n; i++) {
            int pid = (int)(intptr_t) list_get(s->suspendidos_ready, i);
            t_pcb* pcb = scheduler_buscar_pcb(s, pid);
            candidatos[i].pid       = pid;
            candidatos[i].prioridad = pcb ? pcb->prioridad : 0;
            candidatos[i].desde     = pcb ? pcb->suspendido_desde : (struct timespec){0, 0};
        }
        pthread_mutex_unlock(&s->mutex_global);

        if (n > 0) qsort(candidatos, n, sizeof(t_candidato_desuspension), comparar_candidatos_desuspension);

        for (int i = 0; i < n; i++) {
            int pid = candidatos[i].pid;

            pthread_mutex_lock(&s->mutex_km);
            bool ok = km_desuspender_proceso_scheduler(s, pid);
            pthread_mutex_unlock(&s->mutex_km);

            if (!ok) continue;

            pthread_mutex_lock(&s->mutex_global);
            for (int j = 0; j < list_size(s->suspendidos_ready); j++) {
                if ((int)(intptr_t) list_get(s->suspendidos_ready, j) == pid) {
                    list_remove(s->suspendidos_ready, j);
                    break;
                }
            }
            t_pcb* pcb = scheduler_buscar_pcb(s, pid);
            t_proc_estado anterior = pcb ? pcb->estado : PROC_SUSP_READY;
            if (pcb) pcb->estado = PROC_READY;
            pthread_mutex_unlock(&s->mutex_global);

            log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
                     pid, nombre_estado(anterior), nombre_estado(PROC_READY));

            scheduler_encolar_ready(s, pid);
            progreso = true;
            break; // la lista cambió: recalcular candidatos desde cero
        }

        free(candidatos);
    }

    pthread_mutex_unlock(&s->mutex_desuspension);
}

typedef struct {
    int      pid;
    uint32_t id_seg;
    uint32_t tam_seg;
} t_mem_alloc_pendiente;

/*
 * Reintenta, en el orden en que llegaron, los MEM_ALLOC que se habían
 * bloqueado por falta de memoria real (KM_ALLOC_SIN_MEMORIA — ni
 * compactando entraban). Se dispara con el mismo evento que
 * scheduler_intentar_desuspender_todos (KM avisando que liberó memoria).
 *
 * Si el proceso nunca llegó a suspenderse (sigue en BLOCK), alcanza con
 * crear el segmento y pasarlo a READY.
 *
 * Si en cambio ya pasó a SUSP.BLOCK (se cumplió el timeout mientras
 * esperaba), no puede saltar directo a READY: el diagrama de 7 estados
 * exige pasar por SUSP.READY, Y ADEMÁS un proceso suspendido no puede
 * quedar con un segmento vivo en RAM mientras el resto sigue en SWAP. Por
 * eso acá se resuelve en dos fases separadas:
 *   1) Fase peek (MEM_CABE, no mutante): si el segmento que causó el
 *      bloqueo ya entraría, el proceso pasa a SUSP.READY — sin crear nada
 *      todavía.
 *   2) Fase commit: recién con el proceso en SUSP.READY se intenta crear
 *      ese segmento Y hacer el RESUME del resto como una sola unidad (si
 *      no entra todo junto, se deshace el segmento y se reintenta en un
 *      trigger posterior). Sólo si ambas partes entran pasa a READY.
 */
static void scheduler_intentar_completar_mem_allocs_pendientes(t_scheduler_state* s) {
    bool progreso = true;
    while (progreso) {
        progreso = false;

        pthread_mutex_lock(&s->mutex_global);
        int n = list_size(s->mem_allocs_pendientes);
        t_mem_alloc_pendiente* copia = n > 0 ? malloc(n * sizeof(t_mem_alloc_pendiente)) : NULL;
        for (int i = 0; i < n; i++) {
            t_mem_alloc_pendiente* p = list_get(s->mem_allocs_pendientes, i);
            copia[i] = *p;
        }
        pthread_mutex_unlock(&s->mutex_global);

        for (int i = 0; i < n; i++) {
            int pid = copia[i].pid;
            uint32_t id_seg  = copia[i].id_seg;
            uint32_t tam_seg = copia[i].tam_seg;

            pthread_mutex_lock(&s->mutex_global);
            t_pcb* pcb_chk = scheduler_buscar_pcb(s, pid);
            t_proc_estado estado_actual = pcb_chk ? pcb_chk->estado : PROC_EXIT;
            pthread_mutex_unlock(&s->mutex_global);

            if (estado_actual == PROC_SUSP_BLOCK) {
                pthread_mutex_lock(&s->mutex_km);
                bool cabe = km_mem_cabe_scheduler(s, tam_seg);
                pthread_mutex_unlock(&s->mutex_km);

                if (!cabe) continue; // sigue en SUSP.BLOCK; probamos el siguiente pendiente

                pthread_mutex_lock(&s->mutex_global);
                t_pcb* pcb_peek = scheduler_buscar_pcb(s, pid);
                if (pcb_peek && pcb_peek->estado == PROC_SUSP_BLOCK)
                    pcb_peek->estado = PROC_SUSP_READY;
                pthread_mutex_unlock(&s->mutex_global);

                log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
                         pid, nombre_estado(PROC_SUSP_BLOCK), nombre_estado(PROC_SUSP_READY));
            } else if (estado_actual != PROC_BLOCK && estado_actual != PROC_SUSP_READY) {
                continue; // el proceso ya se resolvió por otro lado, o terminó
            }

            pthread_mutex_lock(&s->mutex_km);
            t_km_alloc_resultado res = km_mem_alloc_scheduler(s, -1, pid, id_seg, tam_seg);

            if (res == KM_ALLOC_OK) {
                /*
                 * Chequeo fresco de estado, NO el estado_actual de más arriba:
                 * km_mem_alloc_scheduler puede haber tardado (compactación,
                 * contención de mutex_km), y en ese lapso el
                 * SUSPENSION_TIMEOUT puede haber disparado recién ahora y
                 * suspendido al proceso. Si decidiéramos con el snapshot
                 * viejo, el proceso terminaría en READY sin pasar por RESUME,
                 * dejando el flag "suspendido" de Kernel Memory pegado en
                 * true para siempre aunque el proceso siga corriendo normal.
                 */
                pthread_mutex_lock(&s->mutex_global);
                t_pcb* pcb_fresh = scheduler_buscar_pcb(s, pid);
                bool recien_suspendido = pcb_fresh && pcb_fresh->estado == PROC_SUSP_BLOCK;
                bool venia_suspendido = recien_suspendido
                    || (pcb_fresh && pcb_fresh->estado == PROC_SUSP_READY);
                if (recien_suspendido) pcb_fresh->estado = PROC_SUSP_READY;
                pthread_mutex_unlock(&s->mutex_global);

                if (recien_suspendido)
                    log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
                             pid, nombre_estado(PROC_SUSP_BLOCK), nombre_estado(PROC_SUSP_READY));

                if (venia_suspendido) {
                    // Todo o nada: si el resto no entra junto con el segmento
                    // recién creado, se deshace antes de soltar el lock.
                    bool resumio = km_desuspender_proceso_scheduler(s, pid);
                    if (!resumio) {
                        km_mem_free_interno_scheduler(s, pid, id_seg);
                        res = KM_ALLOC_SIN_MEMORIA;
                    }
                }
            }
            pthread_mutex_unlock(&s->mutex_km);

            if (res != KM_ALLOC_OK) continue; // sigue esperando; probamos el siguiente pendiente

            pthread_mutex_lock(&s->mutex_global);
            for (int j = 0; j < list_size(s->mem_allocs_pendientes); j++) {
                t_mem_alloc_pendiente* p = list_get(s->mem_allocs_pendientes, j);
                if (p->pid == pid) {
                    list_remove(s->mem_allocs_pendientes, j);
                    free(p);
                    break;
                }
            }
            t_pcb* pcb = scheduler_buscar_pcb(s, pid);
            t_proc_estado anterior = pcb ? pcb->estado : estado_actual;
            if (pcb) pcb->estado = PROC_READY;
            pthread_mutex_unlock(&s->mutex_global);

            log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
                     pid, nombre_estado(anterior), nombre_estado(PROC_READY));

            scheduler_encolar_ready(s, pid);
            progreso = true;
            break; // la lista cambió: recalcular desde cero
        }

        free(copia);
    }
}

// ============================================================
// Tracking de CPUs activas (protegido por mutex_cpus)
// ============================================================

static void scheduler_cpu_registrar(t_scheduler_state* s, int fd, int pid) {
    t_cpu_activa* e = malloc(sizeof(t_cpu_activa));
    e->fd  = fd;
    e->pid = pid;
    pthread_mutex_lock(&s->mutex_cpus);
    list_add(s->cpus_activas, e);
    pthread_mutex_unlock(&s->mutex_cpus);
}

static void scheduler_cpu_liberar(t_scheduler_state* s, int fd) {
    pthread_mutex_lock(&s->mutex_cpus);
    for (int i = 0; i < list_size(s->cpus_activas); i++) {
        t_cpu_activa* e = list_get(s->cpus_activas, i);
        if (e->fd == fd) {
            list_remove(s->cpus_activas, i);
            free(e);
            break;
        }
    }
    pthread_mutex_unlock(&s->mutex_cpus);
}

// ============================================================
// Colas READY
// ============================================================

/*
 * Versión interna: asume mutex_global ya tomado.
 * Encola en la cola correspondiente a prioridad del proceso (CMN)
 * o en colas[0] (FIFO/RR).
 */
static void scheduler_encolar_ready_interno(t_scheduler_state* s, int pid) {
    t_pcb* pcb = scheduler_buscar_pcb(s, pid);
    int idx = 0;
    if (s->num_colas > 1 && pcb) {
        idx = pcb->prioridad;
        if (idx >= s->num_colas) idx = s->num_colas - 1;
    }
    queue_push(s->colas[idx], (void*)(intptr_t) pid);
}

/*
 * Versión pública: toma mutex_global, encola y despierta atender_cpu.
 *
 * La preemption CMN no se implementa aquí porque atender_cpu está
 * bloqueado en recv(fd_cpu) esperando data DEL CPU — hacer send() al CPU
 * no desbloquea ese recv().  En cambio, atender_cpu usa un poll de 100 ms
 * (recibir_operacion_rr) y cuando el recv() expira sin datos verifica si
 * llegó un proceso de mayor prioridad; en ese caso envía PREEMPTADO al CPU
 * con el socket vacío, de modo que el CPU lo lee limpiamente.
 */
static void scheduler_encolar_ready(t_scheduler_state* s, int pid) {
    pthread_mutex_lock(&s->mutex_global);
    scheduler_encolar_ready_interno(s, pid);
    pthread_cond_broadcast(&s->cv_ready);
    pthread_mutex_unlock(&s->mutex_global);
}

/*
 * Saca el siguiente proceso listo según prioridad.
 * Para CMN: recorre de mayor a menor prioridad (colas[0] primero).
 *
 * Un mismo PID puede terminar encolado más de una vez: por ejemplo, la
 * carrera descripta en atender_cpu (el timeout de quantum vence justo
 * cuando el CPU ya había mandado una syscall bloqueante) encola al
 * proceso como READY, pero acto seguido esa syscall se procesa igual y
 * lo pasa a BLOCK — la entrada vieja en la cola queda huérfana. Si se
 * despachara esa entrada tal cual, el proceso correría en una CPU
 * mientras el resto del sistema lo sigue considerando bloqueado. Por
 * eso se descarta cualquier entrada cuyo PCB ya no esté realmente en
 * READY en el momento de sacarla de la cola.
 */
static bool scheduler_desencolar_ready(t_scheduler_state* s, int* pid_out) {
    bool hay = false;
    pthread_mutex_lock(&s->mutex_global);
    for (int i = 0; i < s->num_colas && !hay; i++) {
        while (!queue_is_empty(s->colas[i])) {
            int pid = (int)(intptr_t) queue_pop(s->colas[i]);
            t_pcb* pcb = scheduler_buscar_pcb(s, pid);
            if (pcb && pcb->estado == PROC_READY) {
                *pid_out = pid;
                hay = true;
                break;
            }
        }
    }
    pthread_mutex_unlock(&s->mutex_global);
    return hay;
}

/*
 * Retorna true si hay algún proceso esperando en CUALQUIER cola.  Se usa para
 * no desalojar por fin de quantum cuando el proceso actual es el único
 * candidato: desalojarlo para devolverle la CPU a él mismo no cumple ningún
 * propósito y, peor, si el ciclo completo de desalojo+redespacho tarda más
 * que el propio quantum (por delays de instrucción/memoria), el próximo
 * quantum puede expirar antes de que la CPU termine de procesar el anterior,
 * apilando pares desalojo/despacho sin consumir y desalineando el protocolo.
 */
static bool hay_algun_proceso_en_cola(t_scheduler_state* s) {
    bool hay = false;
    pthread_mutex_lock(&s->mutex_global);
    for (int i = 0; i < s->num_colas; i++) {
        if (!queue_is_empty(s->colas[i])) { hay = true; break; }
    }
    pthread_mutex_unlock(&s->mutex_global);
    return hay;
}

/*
 * Retorna true si hay algún proceso en una cola de MAYOR prioridad
 * (índice menor) que prioridad_actual.  Usado para detectar si aplica
 * preemption en CMN.
 */
static bool hay_proceso_mas_prioritario(t_scheduler_state* s, int prioridad_actual,
                                        int* pid_out, int* prio_out) {
    if (s->num_colas <= 1) return false;
    bool hay = false;
    pthread_mutex_lock(&s->mutex_global);
    for (int i = 0; i < prioridad_actual && i < s->num_colas; i++) {
        if (!queue_is_empty(s->colas[i])) {
            // Los PIDs se guardan en la cola como el propio puntero
            // (ver scheduler_encolar_ready_interno), no como puntero A un
            // int: hay que castear el valor de vuelta, nunca desreferenciarlo.
            void* raw = list_get(s->colas[i]->elements, 0);
            *pid_out  = (int)(intptr_t) raw;
            *prio_out = i;
            hay = true;
            break;
        }
    }
    pthread_mutex_unlock(&s->mutex_global);
    return hay;
}

// ============================================================
// Protocolo CPU ↔ Scheduler
// ============================================================

/*
 * Envía un desalojo al CPU (Scheduler → CPU).
 * El CPU lo lee la próxima vez que quiera hablar con el scheduler
 * (después de una syscall o al recibir el siguiente dispatch).
 */
static bool scheduler_enviar_desalojo(int fd_cpu, int pid, const char* motivo) {
    op_code cod = PAQUETE;
    t_cpu_syscall_header header = {
        .pid           = pid,
        .syscall_size  = motivo ? (uint32_t)strlen(motivo) : 0,
        .parametros_size = 0
    };
    if (send(fd_cpu, &cod,    sizeof(op_code),           0) == -1) return false;
    if (send(fd_cpu, &header, sizeof(t_cpu_syscall_header), 0) == -1) return false;
    if (header.syscall_size > 0)
        if (send(fd_cpu, motivo, header.syscall_size, 0) == -1) return false;
    return true;
}

/*
 * turno_inicio marca desde cuándo pid_actual está corriendo en esta cpu.
 * Se necesita porque, cuando además de RR hay preemption por prioridad
 * activa, atender_cpu deja de esperar el quantum entero de una sola vez y
 * en cambio consulta cada 100ms (para poder reaccionar rápido si aparece
 * alguien de mayor prioridad) — un solo timeout corto ya no significa "se
 * acabó el quantum", hay que acumular cuánto pasó desde turno_inicio y
 * compararlo contra el quantum completo. Se actualiza acá, en el único
 * lugar donde de verdad se manda un despacho nuevo.
 */
static bool scheduler_intentar_despachar_cpu(t_scheduler_state* s,
                                               int fd_cpu, int* pid_actual,
                                               struct timespec* turno_inicio) {
    if (*pid_actual != -1) return true;

    int pid = -1;
    if (!scheduler_desencolar_ready(s, &pid)) return false;

    t_pcb* pcb = scheduler_buscar_pcb(s, pid);
    if (!pcb) return false;

    scheduler_cambiar_estado(s, pid, PROC_EXEC);

    if (!cpu_enviar_dispatch(fd_cpu, pid)) {
        log_error(s->logger, "## No se pudo despachar PID %d a CPU", pid);
        return false;
    }

    scheduler_cpu_registrar(s, fd_cpu, pid);
    *pid_actual = pid;
    clock_gettime(CLOCK_MONOTONIC, turno_inicio);
    return true;
}

static void scheduler_replanificar_cpu(t_scheduler_state* s, int fd_cpu,
                                        int* pid_actual, struct timespec* turno_inicio) {
    if (*pid_actual == -1)
        scheduler_intentar_despachar_cpu(s, fd_cpu, pid_actual, turno_inicio);
}

/*
 * La v1.1 del enunciado aclara que MEM_ALLOC, MEM_FREE, MUTEX_CREATE y
 * MUTEX_UNLOCK deben devolver el mismo proceso a la CPU que hizo la llamada
 * (a diferencia de IO/MUTEX_LOCK bloqueante, donde el proceso sí puede perder
 * la CPU). Por eso NO pasa por la cola de READY ni se libera el registro de
 * cpus_activas: se lo redespacha directo al mismo fd, sin darle chance a
 * ningún otro proceso de colarse en esa CPU. Al volver, el quantum arranca
 * de nuevo (turno_inicio se resetea), tal como si fuera un despacho nuevo.
 */
static void scheduler_redespachar_mismo_pid(t_scheduler_state* s, int fd_cpu, int pid,
                                             const char* motivo, struct timespec* turno_inicio) {
    (void) s;
    scheduler_enviar_desalojo(fd_cpu, pid, motivo);
    cpu_enviar_dispatch(fd_cpu, pid);
    clock_gettime(CLOCK_MONOTONIC, turno_inicio);
}

// ============================================================
// Creación de procesos
// ============================================================

static void notificar_km_nuevo_proceso(t_scheduler_state* s,
                                        int pid, const char* path) {
    pthread_mutex_lock(&s->mutex_km);
    op_code cod = KM_CREAR_PROCESO;
    uint32_t path_size = path ? (uint32_t)strlen(path) : 0;
    send(s->fd_km, &cod,       sizeof(op_code),   0);
    send(s->fd_km, &pid,       sizeof(int),        0);
    send(s->fd_km, &path_size, sizeof(uint32_t),   0);
    if (path_size > 0) send(s->fd_km, path, path_size, 0);
    pthread_mutex_unlock(&s->mutex_km);
}

static void scheduler_crear_pcb(t_scheduler_state* s, int pid,
                                  const char* path, int prioridad) {
    t_pcb* pcb = malloc(sizeof(t_pcb));
    pcb->pid               = pid;
    pcb->path_instrucciones = string_duplicate((char*) path);
    pcb->estado            = PROC_NEW;
    pcb->prioridad         = prioridad;
    pcb->prioridad_original = prioridad;

    char* key = clave_pid(pid);
    dictionary_put(s->procesos_por_pid, key, pcb);
    free(key);

    log_info(s->logger, "## (%d) Se crea el proceso - Estado: NEW", pid);
}

// ============================================================
// API pública: crear/destruir estado
// ============================================================

t_scheduler_state* scheduler_state_crear(t_log* logger, int fd_km,
                                          const char* path_proceso_inicial,
                                          int num_colas,
                                          const t_cola_config* configs_colas,
                                          bool queue_preemption,
                                          int suspension_timeout_ms) {
    t_scheduler_state* s = malloc(sizeof(t_scheduler_state));
    s->logger           = logger;
    s->fd_km            = fd_km;
    s->num_colas        = num_colas;
    s->queue_preemption = queue_preemption;
    s->suspension_timeout_ms = suspension_timeout_ms;
    s->next_pid         = 1;
    s->activo           = true;

    // Copiar configuración de colas
    s->configs_colas = malloc(num_colas * sizeof(t_cola_config));
    memcpy(s->configs_colas, configs_colas, num_colas * sizeof(t_cola_config));

    // Campos legacy (útiles para logs y FIFO/RR simple)
    s->algoritmo     = configs_colas[0].algoritmo;
    s->rr_quantum_ms = configs_colas[0].quantum_ms;

    // Crear colas
    s->colas = malloc(num_colas * sizeof(t_queue*));
    for (int i = 0; i < num_colas; i++) s->colas[i] = queue_create();

    s->procesos_por_pid      = dictionary_create();
    s->mutexes_por_nombre    = dictionary_create();
    s->canales_io_por_nombre = dictionary_create();

    pthread_mutex_init(&s->mutex_global, NULL);
    pthread_cond_init(&s->cv_ready, NULL);
    pthread_mutex_init(&s->mutex_km, NULL);
    pthread_mutex_init(&s->mutex_cpus, NULL);
    s->cpus_activas = list_create();

    s->suspendidos_ready = list_create();
    pthread_mutex_init(&s->mutex_desuspension, NULL);

    s->mem_allocs_pendientes = list_create();

    // Proceso inicial (PID 0, prioridad 0)
    scheduler_crear_pcb(s, 0, path_proceso_inicial, 0);
    scheduler_cambiar_estado(s, 0, PROC_READY);
    notificar_km_nuevo_proceso(s, 0, path_proceso_inicial);
    scheduler_encolar_ready(s, 0);

    return s;
}

void scheduler_state_destruir(t_scheduler_state* s) {
    if (!s) return;

    dictionary_iterator(s->canales_io_por_nombre, (void*)liberar_job);
    dictionary_destroy(s->canales_io_por_nombre);

    dictionary_iterator(s->mutexes_por_nombre, mutex_destroy);
    dictionary_destroy(s->mutexes_por_nombre);

    dictionary_iterator(s->procesos_por_pid, pcb_destroy);
    dictionary_destroy(s->procesos_por_pid);

    for (int i = 0; i < s->num_colas; i++) {
        while (!queue_is_empty(s->colas[i])) queue_pop(s->colas[i]);
        queue_destroy(s->colas[i]);
    }
    free(s->colas);
    free(s->configs_colas);

    list_destroy_and_destroy_elements(s->cpus_activas, free);
    list_destroy(s->suspendidos_ready);
    list_destroy_and_destroy_elements(s->mem_allocs_pendientes, free);

    pthread_mutex_destroy(&s->mutex_global);
    pthread_cond_destroy(&s->cv_ready);
    pthread_mutex_destroy(&s->mutex_km);
    pthread_mutex_destroy(&s->mutex_cpus);
    pthread_mutex_destroy(&s->mutex_desuspension);

    free(s);
}

int scheduler_crear_proceso(t_scheduler_state* s,
                              const char* path_instrucciones,
                              int prioridad) {
    pthread_mutex_lock(&s->mutex_global);
    int pid = s->next_pid++;
    scheduler_crear_pcb(s, pid, path_instrucciones, prioridad);
    scheduler_cambiar_estado(s, pid, PROC_READY);
    pthread_mutex_unlock(&s->mutex_global);

    notificar_km_nuevo_proceso(s, pid, path_instrucciones);

    scheduler_encolar_ready(s, pid);
    return pid;
}

// ============================================================
// IO — worker thread
// ============================================================

static void* worker_io(void* arg) {
    t_io_channel* canal = (t_io_channel*) arg;

    while (true) {
        pthread_mutex_lock(&canal->mutex_cola);
        while (queue_is_empty(canal->cola_jobs) && canal->activo)
            pthread_cond_wait(&canal->cond_job, &canal->mutex_cola);

        if (!canal->activo) { pthread_mutex_unlock(&canal->mutex_cola); break; }

        t_io_job* job = queue_pop(canal->cola_jobs);
        pthread_mutex_unlock(&canal->mutex_cola);
        if (!job) continue;

        t_io_request_header header = {
            .pid         = job->pid,
            .tipo_io     = (int) job->tipo_io,
            .parametro_1 = job->parametro_1,
            .parametro_2 = job->parametro_2,
            .payload_size = job->payload ? (int)strlen(job->payload) : 0
        };

        if (!enviar_request_io(canal->fd, &header, job->payload)) {
            log_error(canal->scheduler->logger,
                      "## IO %s se desconectó atendiendo PID %d", canal->nombre, job->pid);
            liberar_job(job);
            break;
        }

        t_io_response_header resp;
        char* payload_resp = NULL;

        if (!recibir_respuesta_io(canal->fd, &resp, &payload_resp)) {
            log_error(canal->scheduler->logger,
                      "## IO %s no respondió para PID %d", canal->nombre, job->pid);
            free(payload_resp);
            liberar_job(job);
            break;
        }

        if (resp.status == 0) {
            /*
             * STDIN: la IO leyó datos del usuario y los devuelve en payload_resp.
             * El scheduler los escribe en la memoria lógica del proceso (en KM).
             * parametro_1 = dir_logica, payload_size = bytes reales leídos.
             */
            if (job->tipo_io == IO_STDIN && payload_resp != NULL && resp.payload_size > 0) {
                pthread_mutex_lock(&canal->scheduler->mutex_km);
                km_escribir_logico_scheduler(canal->scheduler, job->pid,
                                             (uint32_t) job->parametro_1,
                                             (uint32_t) resp.payload_size,
                                             (uint8_t*) payload_resp);
                pthread_mutex_unlock(&canal->scheduler->mutex_km);
            }

            /*
             * Si el proceso ya había sido suspendido (SUSP.BLOCK) mientras
             * esperaba esta IO, no vuelve a READY: pasa a SUSP.READY, donde
             * espera a que se libere memoria para des-suspenderse (ver
             * scheduler_intentar_desuspender_todos). La IO en sí no se
             * cancela nunca; siempre corre hasta terminar.
             *
             * Guarda importante: sólo tocamos el estado si el proceso REALMENTE
             * sigue esperando esta IO (BLOCK o SUSP.BLOCK). El PCB nunca se
             * borra al finalizar un proceso (sólo cambia su estado a EXIT), así
             * que si esta finalización de IO llega tarde — encolada detrás de
             * otros pedidos en el mismo canal, por ejemplo — para un proceso
             * que mientras tanto ya terminó por otro camino (EXIT/SEG_FAULT),
             * NO hay que revivirlo: sin esta guarda quedaría reencolado como
             * READY para siempre, convertido en un zombie que gira en loop.
             */
            pthread_mutex_lock(&canal->scheduler->mutex_global);
            t_pcb* pcb_fin = scheduler_buscar_pcb(canal->scheduler, job->pid);
            bool sigue_esperando = pcb_fin &&
                (pcb_fin->estado == PROC_BLOCK || pcb_fin->estado == PROC_SUSP_BLOCK);
            bool estaba_suspendido = sigue_esperando && pcb_fin->estado == PROC_SUSP_BLOCK;
            t_proc_estado anterior_fin = sigue_esperando ? pcb_fin->estado : PROC_BLOCK;
            t_proc_estado nuevo_fin = estaba_suspendido ? PROC_SUSP_READY : PROC_READY;
            if (sigue_esperando) pcb_fin->estado = nuevo_fin;
            if (estaba_suspendido)
                list_add(canal->scheduler->suspendidos_ready, (void*)(intptr_t) job->pid);
            pthread_mutex_unlock(&canal->scheduler->mutex_global);

            if (!sigue_esperando) {
                log_warning(canal->scheduler->logger,
                    "## (%d) IO %s finalizó pero el proceso ya no está esperándola (estado actual: %s) - se ignora",
                    job->pid, canal->nombre, pcb_fin ? nombre_estado(pcb_fin->estado) : "inexistente");
                free(payload_resp);
                liberar_job(job);
                continue;
            }

            log_info(canal->scheduler->logger, "## (%d) Pasa del estado %s al estado %s",
                     job->pid, nombre_estado(anterior_fin), nombre_estado(nuevo_fin));

            if (estaba_suspendido) {
                log_info(canal->scheduler->logger, "## (%d) finalizó IO y pasa a SUSP. READY", job->pid);
                /*
                 * La memoria que este proceso necesita puede haberse liberado
                 * ANTES de que llegara a ser candidato (p.ej. al suspenderse
                 * otro proceso mientras este todavía estaba en SUSP.BLOCK
                 * esperando su propia IO). Sin este intento acá, esa ventana
                 * de memoria disponible se pierde para siempre: nada más va a
                 * volver a avisar "memoria disponible" si nadie libera nada
                 * nuevo después.
                 */
                scheduler_intentar_desuspender_todos(canal->scheduler);
            } else {
                scheduler_encolar_ready(canal->scheduler, job->pid);
                log_info(canal->scheduler->logger, "## (%d) finalizó IO y pasa a READY", job->pid);
            }
        } else {
            log_error(canal->scheduler->logger,
                      "## (%d) IO %s finalizó con error", job->pid, canal->nombre);
        }

        free(payload_resp);
        liberar_job(job);
    }

    return NULL;
}

bool scheduler_registrar_io(t_scheduler_state* s,
                              const char* nombre_io, int fd) {
    if (!s || !nombre_io || fd < 0) return false;

    pthread_mutex_lock(&s->mutex_global);
    if (dictionary_has_key(s->canales_io_por_nombre, (char*) nombre_io)) {
        pthread_mutex_unlock(&s->mutex_global);
        return false;
    }

    t_io_channel* canal = malloc(sizeof(t_io_channel));
    canal->nombre    = string_duplicate((char*) nombre_io);
    canal->fd        = fd;
    canal->cola_jobs = queue_create();
    canal->activo    = true;
    canal->scheduler = s;
    pthread_mutex_init(&canal->mutex_cola, NULL);
    pthread_cond_init(&canal->cond_job, NULL);

    if (pthread_create(&canal->hilo_worker, NULL, worker_io, canal) != 0) {
        queue_destroy(canal->cola_jobs);
        pthread_mutex_destroy(&canal->mutex_cola);
        pthread_cond_destroy(&canal->cond_job);
        free(canal->nombre);
        free(canal);
        pthread_mutex_unlock(&s->mutex_global);
        return false;
    }

    dictionary_put(s->canales_io_por_nombre, canal->nombre, canal);
    log_info(s->logger, "## IO %s Conectada", canal->nombre);
    pthread_mutex_unlock(&s->mutex_global);
    return true;
}

typedef struct {
    t_scheduler_state* s;
    int pid;
    struct timespec bloqueado_desde; // snapshot: distingue este BLOCK de uno posterior
} t_timeout_susp_args;

/*
 * Por cada Proceso que entra a BLOCK se dispara uno de estos hilos. Si al
 * cumplirse SUSPENSION_TIMEOUT el proceso TODAVÍA sigue en el MISMO episodio
 * de BLOCK (la IO no terminó), pasa a SUSP.BLOCK y le pedimos a Kernel Memory
 * que mueva su memoria a SWAP. La IO en curso no se toca: sigue corriendo igual.
 *
 * Comparamos bloqueado_desde contra el valor capturado al lanzar el hilo: si
 * el proceso ya salió de este BLOCK y entró a uno nuevo (otra IO, más tarde),
 * pcb->bloqueado_desde habrá cambiado y este timer, ya obsoleto, no debe
 * hacer nada — si no, un timer viejo podría suspender de más un bloqueo
 * posterior que todavía no cumplió su propio timeout.
 */
static void* hilo_timeout_suspension(void* arg) {
    t_timeout_susp_args* a = (t_timeout_susp_args*) arg;
    t_scheduler_state* s = a->s;
    int pid = a->pid;
    struct timespec bloqueado_desde = a->bloqueado_desde;
    free(a);

    usleep((useconds_t) s->suspension_timeout_ms * 1000);

    pthread_mutex_lock(&s->mutex_global);
    t_pcb* pcb = scheduler_buscar_pcb(s, pid);
    bool misma_epoca = pcb &&
        pcb->bloqueado_desde.tv_sec  == bloqueado_desde.tv_sec &&
        pcb->bloqueado_desde.tv_nsec == bloqueado_desde.tv_nsec;
    bool debe_suspender = pcb && misma_epoca && pcb->estado == PROC_BLOCK;
    if (debe_suspender) {
        pcb->estado = PROC_SUSP_BLOCK;
        clock_gettime(CLOCK_MONOTONIC, &pcb->suspendido_desde);
    }
    pthread_mutex_unlock(&s->mutex_global);

    if (!debe_suspender) return NULL;

    log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
             pid, nombre_estado(PROC_BLOCK), nombre_estado(PROC_SUSP_BLOCK));

    pthread_mutex_lock(&s->mutex_km);
    bool ok = km_suspender_proceso_scheduler(s, pid);
    pthread_mutex_unlock(&s->mutex_km);

    if (!ok)
        log_warning(s->logger, "## (%d) No se pudo suspender: SWAP insuficiente", pid);

    return NULL;
}

static void scheduler_lanzar_timeout_suspension(t_scheduler_state* s, int pid,
                                                 struct timespec bloqueado_desde) {
    t_timeout_susp_args* args = malloc(sizeof(t_timeout_susp_args));
    args->s   = s;
    args->pid = pid;
    args->bloqueado_desde = bloqueado_desde;

    pthread_t hilo;
    pthread_create(&hilo, NULL, hilo_timeout_suspension, args);
    pthread_detach(hilo);
}

/*
 * Cualquier motivo de bloqueo (IO, mutex, memoria) dispara el mismo
 * mecanismo de mediano plazo: si el proceso sigue bloqueado al cabo de
 * SUSPENSION_TIMEOUT, pasa a SUSP.BLOCK para liberar la memoria que tenga
 * mientras espera. Se llama justo después de scheduler_cambiar_estado a
 * PROC_BLOCK, sin importar el motivo del bloqueo.
 */
static void scheduler_iniciar_medicion_bloqueo(t_scheduler_state* s, int pid) {
    struct timespec bloqueado_desde;
    clock_gettime(CLOCK_MONOTONIC, &bloqueado_desde);

    pthread_mutex_lock(&s->mutex_global);
    t_pcb* pcb = scheduler_buscar_pcb(s, pid);
    if (pcb) pcb->bloqueado_desde = bloqueado_desde;
    pthread_mutex_unlock(&s->mutex_global);

    scheduler_lanzar_timeout_suspension(s, pid, bloqueado_desde);
}

bool scheduler_enviar_trabajo_io(t_scheduler_state* s, int pid,
                                  t_io_tipo tipo_io,
                                  int parametro_1, int parametro_2,
                                  const char* payload) {
    const char* nombre_io = tipo_io == IO_SLEEP  ? "SLEEP"  :
                            tipo_io == IO_STDIN  ? "STDIN"  :
                            tipo_io == IO_STDOUT ? "STDOUT" : "DESCONOCIDA";

    pthread_mutex_lock(&s->mutex_global);
    t_io_channel* canal = dictionary_get(s->canales_io_por_nombre, (char*) nombre_io);
    pthread_mutex_unlock(&s->mutex_global);

    if (!canal) {
        log_error(s->logger, "## No hay IO %s para atender PID %d", nombre_io, pid);
        return false;
    }

    t_io_job* job = malloc(sizeof(t_io_job));
    job->pid        = pid;
    job->tipo_io    = tipo_io;
    job->parametro_1 = parametro_1;
    job->parametro_2 = parametro_2;
    job->payload    = payload ? string_duplicate((char*) payload) : NULL;

    pthread_mutex_lock(&canal->mutex_cola);
    queue_push(canal->cola_jobs, job);
    pthread_cond_signal(&canal->cond_job);
    pthread_mutex_unlock(&canal->mutex_cola);

    log_info(s->logger, "## (%d) - Solicitó syscall: %s", pid, nombre_io);
    scheduler_cambiar_estado(s, pid, PROC_BLOCK);
    scheduler_iniciar_medicion_bloqueo(s, pid);
    return true;
}

// ============================================================
// Mutex de kernel con herencia de prioridad
// ============================================================

void scheduler_mutex_create(t_scheduler_state* s, const char* nombre) {
    pthread_mutex_lock(&s->mutex_global);
    if (!dictionary_has_key(s->mutexes_por_nombre, (char*) nombre)) {
        t_mutex_kernel* mx = malloc(sizeof(t_mutex_kernel));
        mx->nombre     = string_duplicate((char*) nombre);
        mx->pid_duenio = -1;
        mx->bloqueados = queue_create();
        dictionary_put(s->mutexes_por_nombre, mx->nombre, mx);
    }
    pthread_mutex_unlock(&s->mutex_global);
}

void scheduler_mutex_lock(t_scheduler_state* s, int pid, const char* nombre) {
    pthread_mutex_lock(&s->mutex_global);

    t_mutex_kernel* mx = scheduler_buscar_mutex(s, nombre);
    if (!mx) {
        mx = malloc(sizeof(t_mutex_kernel));
        mx->nombre     = string_duplicate((char*) nombre);
        mx->pid_duenio = -1;
        mx->bloqueados = queue_create();
        dictionary_put(s->mutexes_por_nombre, mx->nombre, mx);
    }

    bool quedo_bloqueado = false;

    if (mx->pid_duenio == -1) {
        mx->pid_duenio = pid;
        log_info(s->logger, "## (%d) Toma el Mutex %s", pid, nombre);
    } else {
        int* bloqueado = malloc(sizeof(int));
        *bloqueado = pid;
        queue_push(mx->bloqueados, bloqueado);
        scheduler_cambiar_estado(s, pid, PROC_BLOCK);
        quedo_bloqueado = true;

        /*
         * Herencia de prioridad: si el proceso bloqueado tiene mayor prioridad
         * (número menor) que el dueño actual, el dueño hereda temporalmente
         * esa prioridad para evitar inversión de prioridad.
         * Al hacer MUTEX_UNLOCK se restaura la prioridad original.
         */
        if (s->num_colas > 1) {
            t_pcb* pcb_req    = scheduler_buscar_pcb(s, pid);
            t_pcb* pcb_holder = scheduler_buscar_pcb(s, mx->pid_duenio);
            if (pcb_req && pcb_holder &&
                pcb_req->prioridad < pcb_holder->prioridad) {
                log_info(s->logger,
                    "## (%d) hereda prioridad %d de (%d) por Mutex %s",
                    mx->pid_duenio, pcb_req->prioridad, pid, nombre);
                log_info(s->logger,
                    "## %d Cambio de prioridad: %d - %d",
                    mx->pid_duenio, pcb_holder->prioridad, pcb_req->prioridad);
                pcb_holder->prioridad = pcb_req->prioridad;
            }
        }
    }

    pthread_mutex_unlock(&s->mutex_global);

    // Fuera del lock: scheduler_iniciar_medicion_bloqueo toma mutex_global
    // por su cuenta.
    if (quedo_bloqueado) scheduler_iniciar_medicion_bloqueo(s, pid);
}

void scheduler_mutex_unlock(t_scheduler_state* s, int pid, const char* nombre) {
    pthread_mutex_lock(&s->mutex_global);

    t_mutex_kernel* mx = scheduler_buscar_mutex(s, nombre);
    if (!mx || mx->pid_duenio != pid) {
        pthread_mutex_unlock(&s->mutex_global);
        return;
    }

    // Restaurar prioridad original si fue heredada
    if (s->num_colas > 1) {
        t_pcb* pcb_holder = scheduler_buscar_pcb(s, pid);
        if (pcb_holder && pcb_holder->prioridad != pcb_holder->prioridad_original) {
            log_info(s->logger,
                "## (%d) restaura prioridad %d al liberar Mutex %s",
                pid, pcb_holder->prioridad_original, nombre);
            log_info(s->logger,
                "## %d Cambio de prioridad: %d - %d",
                pid, pcb_holder->prioridad, pcb_holder->prioridad_original);
            pcb_holder->prioridad = pcb_holder->prioridad_original;
        }
    }

    mx->pid_duenio = -1;
    log_info(s->logger, "## (%d) Libera el Mutex %s", pid, nombre);

    bool quedo_suspendido = false;

    if (!queue_is_empty(mx->bloqueados)) {
        int* sig = queue_pop(mx->bloqueados);
        mx->pid_duenio = *sig;
        log_info(s->logger, "## (%d) Toma el Mutex %s", *sig, nombre);

        /*
         * Si mientras esperaba el mutex se cumplió el SUSPENSION_TIMEOUT, su
         * memoria ya está en SWAP (ver hilo_timeout_suspension): no puede
         * volver directo a READY, tiene que pasar por SUSP.READY igual que
         * el caso análogo en worker_io, y que sea
         * scheduler_intentar_desuspender_todos quien le devuelva la memoria
         * cuando haya lugar.
         */
        t_pcb* pcb_sig = scheduler_buscar_pcb(s, *sig);
        if (pcb_sig && pcb_sig->estado == PROC_SUSP_BLOCK) {
            pcb_sig->estado = PROC_SUSP_READY;
            list_add(s->suspendidos_ready, (void*)(intptr_t) *sig);
            log_info(s->logger, "## (%d) Pasa del estado %s al estado %s",
                     *sig, nombre_estado(PROC_SUSP_BLOCK), nombre_estado(PROC_SUSP_READY));
            quedo_suspendido = true;
        } else {
            scheduler_cambiar_estado(s, *sig, PROC_READY);
            // Encolar sin llamar scheduler_encolar_ready (ya tenemos el mutex)
            scheduler_encolar_ready_interno(s, *sig);
            pthread_cond_broadcast(&s->cv_ready);
        }
        free(sig);
    }

    pthread_mutex_unlock(&s->mutex_global);

    // Fuera del lock: scheduler_intentar_desuspender_todos toma mutex_global.
    if (quedo_suspendido) scheduler_intentar_desuspender_todos(s);
}

// ============================================================
// Manejador de CPU
// ============================================================

static int recibir_operacion_rr(int fd, int quantum_ms) {
    struct timeval tv = {
        .tv_sec  = quantum_ms / 1000,
        .tv_usec = (quantum_ms % 1000) * 1000
    };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    int cod;
    ssize_t n = recv(fd, &cod, sizeof(int), 0);

    struct timeval tv0 = { .tv_sec = 0, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv0, sizeof(tv0));

    if (n > 0)  return cod;
    if (n == 0) return -1;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return -2;
    return -1;
}

static void atender_cpu(int fd, t_scheduler_state* s, t_log* logger) {
    int pid_actual = -1;
    struct timespec turno_inicio = {0};

    while (s->activo) {
        // Esperar hasta que haya un proceso listo o el scheduler cierre
        pthread_mutex_lock(&s->mutex_global);
        while (pid_actual == -1 && s->activo) {
            bool hay = false;
            for (int i = 0; i < s->num_colas; i++) {
                if (!queue_is_empty(s->colas[i])) { hay = true; break; }
            }
            if (hay) break;
            pthread_cond_wait(&s->cv_ready, &s->mutex_global);
        }
        pthread_mutex_unlock(&s->mutex_global);

        if (!s->activo) break;

        if (pid_actual == -1) {
            if (!scheduler_intentar_despachar_cpu(s, fd, &pid_actual, &turno_inicio))
                continue;
        }

        // Determinar estrategia de recepción según la cola del proceso actual
        t_pcb* pcb_curr = scheduler_buscar_pcb(s, pid_actual);
        int prioridad_curr = (pcb_curr && s->num_colas > 1) ? pcb_curr->prioridad : 0;
        if (prioridad_curr >= s->num_colas) prioridad_curr = s->num_colas - 1;
        t_cola_config cfg = s->configs_colas[prioridad_curr];

        bool es_rr       = (cfg.algoritmo == ALGO_RR);
        // La preemption por prioridad no depende del algoritmo de la cola
        // que está corriendo: RR regula la rotación DENTRO de un mismo
        // nivel de prioridad; esto regula quién corta a quién ENTRE
        // niveles, y tiene que poder cortar a cualquiera (RR o FIFO) en
        // cuanto aparece alguien de mayor prioridad.
        bool preemptive  = (s->queue_preemption && s->num_colas > 1);

        int cod;
        if (es_rr && preemptive) {
            // No se puede esperar el quantum entero de una sola vez: hay
            // que revisar cada 100ms si apareció alguien de mayor
            // prioridad, si no el desalojo por prioridad tardaría hasta
            // un quantum completo en notarse.
            cod = recibir_operacion_rr(fd, 100);
        } else if (es_rr) {
            cod = recibir_operacion_rr(fd, cfg.quantum_ms);
        } else if (preemptive) {
            // Poll cada 100 ms para detectar procesos de mayor prioridad
            cod = recibir_operacion_rr(fd, 100);
        } else {
            cod = recibir_operacion(fd);
        }

        if (cod == -2) {
            int pid_preempt = -1, prio_preempt = -1;
            bool aplica_prioridad = preemptive &&
                hay_proceso_mas_prioritario(s, prioridad_curr, &pid_preempt, &prio_preempt);

            bool aplica_quantum = false;
            if (es_rr && !aplica_prioridad) {
                if (preemptive) {
                    // Acá cada timeout individual fue de sólo 100ms: hay que
                    // sumar cuánto pasó en total desde que arrancó el turno
                    // y compararlo contra el quantum completo.
                    struct timespec ahora;
                    clock_gettime(CLOCK_MONOTONIC, &ahora);
                    long transcurrido_ms = (ahora.tv_sec  - turno_inicio.tv_sec)  * 1000
                                         + (ahora.tv_nsec - turno_inicio.tv_nsec) / 1000000;
                    aplica_quantum = transcurrido_ms >= cfg.quantum_ms;
                } else {
                    // El único recv() ya esperó el quantum completo.
                    aplica_quantum = true;
                }
                aplica_quantum = aplica_quantum && hay_algun_proceso_en_cola(s);
            }

            if (aplica_quantum || aplica_prioridad) {
                /*
                 * Carrera real entre el timeout del scheduler y el CPU: el
                 * CPU pudo haber mandado una syscall bloqueante (p.ej.
                 * SLEEP) justo en el borde del quantum, y esos bytes
                 * todavía no habían llegado cuando recibir_operacion_rr
                 * devolvió el timeout. Si desalojáramos igual, ese pid
                 * quedaría marcado READY (y hasta redespachado) mientras
                 * su syscall real sigue en viaje — el proceso terminaría
                 * corriendo instrucciones nuevas sin haber esperado la
                 * IO que realmente pidió. Por eso, antes de desalojar, se
                 * da una ventana corta para que esa syscall (si existe)
                 * llegue: si llega, se la procesa como la syscall genuina
                 * de pid_actual (más abajo, sin pasar por READY).
                 */
                int cod_gracia = recibir_operacion_rr(fd, 200);
                if (cod_gracia == PAQUETE) {
                    cod = PAQUETE;
                } else if (aplica_quantum) {
                    log_info(logger, "## (%d) - Desalojado por fin de quantum", pid_actual);
                    scheduler_cpu_liberar(s, fd);
                    scheduler_enviar_desalojo(fd, pid_actual, "FIN_QUANTUM");
                    scheduler_cambiar_estado(s, pid_actual, PROC_READY);
                    scheduler_encolar_ready(s, pid_actual);
                    pid_actual = -1;
                } else {
                    log_info(logger,
                        "## (%d) Prioridad: %d - Desalojado por cola más prioritaria por el proceso %d con prioridad %d",
                        pid_actual, prioridad_curr, pid_preempt, prio_preempt);
                    scheduler_cpu_liberar(s, fd);
                    scheduler_enviar_desalojo(fd, pid_actual, "PREEMPTADO");
                    scheduler_cambiar_estado(s, pid_actual, PROC_READY);
                    scheduler_encolar_ready(s, pid_actual);
                    pid_actual = -1;
                }
            }

            // Si no aplica preemption, o si la ventana de gracia trajo el
            // mensaje real (cod == PAQUETE), seguimos abajo con el flujo
            // normal en vez de "continue".
            if (cod != PAQUETE) continue;
        }

        if (cod == -1) {
            log_error(logger, "## CPU desconectada del Scheduler");
            if (pid_actual != -1) scheduler_cpu_liberar(s, fd);
            break;
        }

        if (cod != PAQUETE) continue;

        int pid = 0;
        char* syscall    = NULL;
        char* parametros = NULL;

        if (!cpu_recibir_syscall_body(fd, &pid, &syscall, &parametros)) {
            free(syscall); free(parametros);
            if (pid_actual != -1) scheduler_cpu_liberar(s, fd);
            break;
        }

        if (pid != pid_actual) {
            /*
             * Syscall tardía de un proceso que fue desalojado (por quantum o
             * por prioridad) justo cuando ya la había mandado. El desalojo
             * que provocó esto ya se encargó de pasarlo a READY y
             * encolarlo, así que acá sólo hace falta aplicar el efecto real
             * de la syscall — no se puede (ni hay que) devolverle esta cpu,
             * que ya tiene otro proceso.
             *
             * Esto casi siempre es un pedido GENUINO que llegó tarde por la
             * carrera, no un duplicado — el CPU ya avanzó su PC como si se
             * hubiera mandado bien, así que si se descarta en silencio esa
             * instrucción se pierde para siempre (nadie la va a volver a
             * mandar). Confirmado en la práctica dos veces: con STDIN (un
             * pedido tardío ignorado nunca llegó al módulo IO) y con EXIT
             * bajo inanición por prioridad (un proceso de baja prioridad
             * puede no volver a ser despachado nunca, así que "esperar a que
             * lo reintente en su próximo turno" no alcanza — ese turno puede
             * no llegar jamás). Por eso se aplica el efecto real siempre.
             *
             * La única excepción real es un duplicado GENUINO: un EXIT o
             * SEG_FAULT que llega para un proceso que, por otro camino, ya
             * había terminado. Ahí sí hay que ignorarlo — aplicar la
             * finalización dos veces tocaría un PCB que Kernel Memory ya
             * liberó. Se distingue mirando si el proceso ya está en EXIT.
             */
            t_pcb* pcb_tardio = scheduler_buscar_pcb(s, pid);
            bool es_duplicado_terminal =
                (strcmp(syscall, "EXIT") == 0 || strcmp(syscall, "SEG_FAULT") == 0) &&
                (!pcb_tardio || pcb_tardio->estado == PROC_EXIT);

            log_info(logger,
                "## (%d) %s tardío tras ser desalojado (cpu ya tiene a %d) - %s",
                pid, syscall, pid_actual,
                es_duplicado_terminal ? "mensaje duplicado, se ignora" : "se aplica igual");

            if (es_duplicado_terminal) {
                free(syscall); free(parametros);
                continue;
            }

            if (strcmp(syscall, "EXIT") == 0 || strcmp(syscall, "SEG_FAULT") == 0) {
                scheduler_cambiar_estado(s, pid, PROC_EXIT);
                log_info(logger, "## (%d) finalizó su ejecución con motivo de %s", pid, syscall);
                pthread_mutex_lock(&s->mutex_km);
                km_finish_proceso_scheduler(s, pid);
                pthread_mutex_unlock(&s->mutex_km);
            } else if (strcmp(syscall, "INIT_PROC") == 0) {
                char* path = NULL;
                int prioridad_hijo = 0;
                if (parametros) {
                    char** partes = string_split(parametros, "|");
                    if (partes) {
                        if (partes[0]) path = string_duplicate(partes[0]);
                        if (partes[1]) prioridad_hijo = atoi(partes[1]);
                        for (int i = 0; partes[i]; i++) free(partes[i]);
                        free(partes);
                    }
                }
                if (prioridad_hijo >= s->num_colas) prioridad_hijo = s->num_colas - 1;
                int nuevo_pid = scheduler_crear_proceso(s, path ? path : "", prioridad_hijo);
                free(path);
                log_info(logger, "## (%d) crea proceso hijo %d", pid, nuevo_pid);
            } else if (strcmp(syscall, "SLEEP") == 0) {
                int ms = parametros ? atoi(parametros) : 0;
                scheduler_enviar_trabajo_io(s, pid, IO_SLEEP, ms, 0, NULL);
            } else if (strcmp(syscall, "MUTEX_LOCK") == 0) {
                scheduler_mutex_lock(s, pid, parametros ? parametros : "");
            } else if (strcmp(syscall, "MUTEX_UNLOCK") == 0) {
                scheduler_mutex_unlock(s, pid, parametros ? parametros : "");
            } else if (strcmp(syscall, "MUTEX_CREATE") == 0) {
                scheduler_mutex_create(s, parametros ? parametros : "");
            } else if (strcmp(syscall, "STDIN") == 0) {
                int dir_logica = 0, tamanio = 0;
                if (parametros) {
                    char** partes = string_split(parametros, "|");
                    if (partes) {
                        if (partes[0]) dir_logica = atoi(partes[0]);
                        if (partes[1]) tamanio    = atoi(partes[1]);
                        for (int i = 0; partes[i]; i++) free(partes[i]);
                        free(partes);
                    }
                }
                scheduler_enviar_trabajo_io(s, pid, IO_STDIN, dir_logica, tamanio, NULL);
            } else if (strcmp(syscall, "STDOUT") == 0) {
                int dir_logica = 0, tamanio = 0;
                if (parametros) {
                    char** partes = string_split(parametros, "|");
                    if (partes) {
                        if (partes[0]) dir_logica = atoi(partes[0]);
                        if (partes[1]) tamanio    = atoi(partes[1]);
                        for (int i = 0; partes[i]; i++) free(partes[i]);
                        free(partes);
                    }
                }
                char* datos = NULL;
                if (tamanio > 0) {
                    datos = malloc(tamanio + 1);
                    pthread_mutex_lock(&s->mutex_km);
                    bool ok = km_leer_logico_scheduler(s, pid, (uint32_t) dir_logica,
                                                        (uint32_t) tamanio, (uint8_t*) datos);
                    pthread_mutex_unlock(&s->mutex_km);
                    if (!ok) { free(datos); datos = NULL; }
                    else datos[tamanio] = '\0';
                }
                scheduler_enviar_trabajo_io(s, pid, IO_STDOUT, dir_logica, tamanio, datos);
                free(datos);
            } else if (strcmp(syscall, "MEM_ALLOC") == 0) {
                uint32_t id_seg = 0, tam_seg = 0;
                if (parametros) {
                    char** partes = string_split(parametros, "|");
                    if (partes) {
                        if (partes[0]) id_seg  = (uint32_t) atoi(partes[0]);
                        if (partes[1]) tam_seg = (uint32_t) atoi(partes[1]);
                        for (int i = 0; partes[i]; i++) free(partes[i]);
                        free(partes);
                    }
                }
                // fd_caller = -1: este pid ya no está en ninguna cpu ahora
                // mismo, así que no hay ninguna conexión que excluir del
                // desalojo por compactación (a diferencia del camino normal,
                // ver km_mem_alloc_scheduler).
                pthread_mutex_lock(&s->mutex_km);
                t_km_alloc_resultado res = km_mem_alloc_scheduler(s, -1, pid, id_seg, tam_seg);
                pthread_mutex_unlock(&s->mutex_km);

                if (res == KM_ALLOC_SIN_MEMORIA) {
                    // Mismo bloqueo que en el camino normal: el desalojo
                    // que provocó que esto llegara tarde ya lo había puesto
                    // en READY, así que hay que pisarlo a BLOCK y anotar el
                    // pedido para reintentar más tarde.
                    t_mem_alloc_pendiente* p = malloc(sizeof(t_mem_alloc_pendiente));
                    p->pid = pid; p->id_seg = id_seg; p->tam_seg = tam_seg;
                    pthread_mutex_lock(&s->mutex_global);
                    list_add(s->mem_allocs_pendientes, p);
                    t_pcb* pcb_pend = scheduler_buscar_pcb(s, pid);
                    if (pcb_pend) pcb_pend->estado = PROC_BLOCK;
                    pthread_mutex_unlock(&s->mutex_global);
                    scheduler_iniciar_medicion_bloqueo(s, pid);
                }
            } else if (strcmp(syscall, "MEM_FREE") == 0) {
                uint32_t id_seg = parametros ? (uint32_t) atoi(parametros) : 0;
                pthread_mutex_lock(&s->mutex_km);
                km_mem_free_scheduler(s, pid, id_seg);
                pthread_mutex_unlock(&s->mutex_km);
            }
            free(syscall); free(parametros);
            continue;
        }

        // -------- EXIT --------
        if (strcmp(syscall, "EXIT") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: EXIT", pid_actual);
            scheduler_cpu_liberar(s, fd);
            scheduler_cambiar_estado(s, pid_actual, PROC_EXIT);
            log_info(logger, "## (%d) finalizó su ejecución con motivo de EXIT", pid_actual);

            pthread_mutex_lock(&s->mutex_km);
            km_finish_proceso_scheduler(s, pid_actual);
            pthread_mutex_unlock(&s->mutex_km);

            scheduler_enviar_desalojo(fd, pid_actual, "EXIT");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- SEG_FAULT --------
        /*
         * La CPU detectó una violación de segmento (dirección lógica inválida).
         * El proceso pasa a EXIT: no tiene sentido seguir ejecutándolo.
         */
        if (strcmp(syscall, "SEG_FAULT") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: SEG_FAULT", pid_actual);
            scheduler_cpu_liberar(s, fd);
            scheduler_cambiar_estado(s, pid_actual, PROC_EXIT);
            log_info(logger, "## (%d) finalizó su ejecución con motivo de SEG_FAULT", pid_actual);

            pthread_mutex_lock(&s->mutex_km);
            km_finish_proceso_scheduler(s, pid_actual);
            pthread_mutex_unlock(&s->mutex_km);

            scheduler_enviar_desalojo(fd, pid_actual, "EXIT");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- INIT_PROC --------
        if (strcmp(syscall, "INIT_PROC") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: INIT_PROC", pid_actual);

            char* path = NULL;
            int prioridad_hijo = 0;
            if (parametros) {
                char** parts = string_split(parametros, "|");
                if (parts) {
                    if (parts[0]) path = string_duplicate(parts[0]);
                    if (parts[1]) prioridad_hijo = atoi(parts[1]);
                    for (int i = 0; parts[i]; i++) free(parts[i]);
                    free(parts);
                }
            }

            if (prioridad_hijo >= s->num_colas) prioridad_hijo = s->num_colas - 1;
            int nuevo_pid = scheduler_crear_proceso(s, path ? path : "", prioridad_hijo);
            free(path);
            log_info(logger, "## (%d) crea proceso hijo %d", pid_actual, nuevo_pid);

            scheduler_cpu_liberar(s, fd);
            scheduler_cambiar_estado(s, pid_actual, PROC_READY);
            scheduler_encolar_ready(s, pid_actual);
            scheduler_enviar_desalojo(fd, pid_actual, "INIT_PROC");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- SLEEP --------
        if (strcmp(syscall, "SLEEP") == 0) {
            int ms = parametros ? atoi(parametros) : 0;
            scheduler_cpu_liberar(s, fd);
            scheduler_enviar_trabajo_io(s, pid_actual, IO_SLEEP, ms, 0, NULL);
            scheduler_enviar_desalojo(fd, pid_actual, "SLEEP");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- STDOUT --------
        /*
         * El proceso quiere imprimir tamanio bytes desde dir_logica.
         * El scheduler los lee de KM (acceso lógico) y los pasa como payload
         * al módulo IO STDOUT, que los imprime en pantalla.
         */
        if (strcmp(syscall, "STDOUT") == 0) {
            int dir_logica = 0, tamanio = 0;
            if (parametros) {
                char** partes = string_split(parametros, "|");
                if (partes) {
                    if (partes[0]) dir_logica = atoi(partes[0]);
                    if (partes[1]) tamanio    = atoi(partes[1]);
                    for (int i = 0; partes[i]; i++) free(partes[i]);
                    free(partes);
                }
            }

            char* datos = NULL;
            if (tamanio > 0) {
                datos = malloc(tamanio + 1);
                pthread_mutex_lock(&s->mutex_km);
                bool ok = km_leer_logico_scheduler(s, pid_actual,
                                                    (uint32_t)dir_logica,
                                                    (uint32_t)tamanio,
                                                    (uint8_t*) datos);
                pthread_mutex_unlock(&s->mutex_km);
                if (!ok) { free(datos); datos = NULL; }
                else datos[tamanio] = '\0';
            }

            scheduler_cpu_liberar(s, fd);
            scheduler_enviar_trabajo_io(s, pid_actual, IO_STDOUT,
                                         dir_logica, tamanio, datos);
            free(datos);
            scheduler_enviar_desalojo(fd, pid_actual, "STDOUT");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- STDIN --------
        /*
         * El proceso quiere leer tamanio bytes del usuario y guardarlos
         * en dir_logica.  El scheduler pasa el pedido a IO STDIN;
         * cuando IO responde con los datos, worker_io los escribe en KM.
         */
        if (strcmp(syscall, "STDIN") == 0) {
            int dir_logica = 0, tamanio = 0;
            if (parametros) {
                char** partes = string_split(parametros, "|");
                if (partes) {
                    if (partes[0]) dir_logica = atoi(partes[0]);
                    if (partes[1]) tamanio    = atoi(partes[1]);
                    for (int i = 0; partes[i]; i++) free(partes[i]);
                    free(partes);
                }
            }

            scheduler_cpu_liberar(s, fd);
            // parametro_1 = dir_logica, parametro_2 = tamanio
            // worker_io usará parametro_1 para saber dónde escribir en KM
            scheduler_enviar_trabajo_io(s, pid_actual, IO_STDIN,
                                         dir_logica, tamanio, NULL);
            scheduler_enviar_desalojo(fd, pid_actual, "STDIN");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- MUTEX_CREATE --------
        if (strcmp(syscall, "MUTEX_CREATE") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: MUTEX_CREATE", pid_actual);
            scheduler_mutex_create(s, parametros ? parametros : "");
            scheduler_redespachar_mismo_pid(s, fd, pid_actual, "MUTEX_CREATE", &turno_inicio);
            free(syscall); free(parametros);
            continue;
        }

        // -------- MUTEX_LOCK --------
        if (strcmp(syscall, "MUTEX_LOCK") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: MUTEX_LOCK", pid_actual);
            scheduler_mutex_lock(s, pid_actual, parametros ? parametros : "");

            t_pcb* pcb_lock = scheduler_buscar_pcb(s, pid_actual);
            scheduler_cpu_liberar(s, fd);
            if (pcb_lock && pcb_lock->estado != PROC_BLOCK) {
                scheduler_cambiar_estado(s, pid_actual, PROC_READY);
                scheduler_encolar_ready(s, pid_actual);
            }
            scheduler_enviar_desalojo(fd, pid_actual, "MUTEX_LOCK");
            pid_actual = -1;
            free(syscall); free(parametros);
            scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            continue;
        }

        // -------- MUTEX_UNLOCK --------
        if (strcmp(syscall, "MUTEX_UNLOCK") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: MUTEX_UNLOCK", pid_actual);
            scheduler_mutex_unlock(s, pid_actual, parametros ? parametros : "");
            scheduler_redespachar_mismo_pid(s, fd, pid_actual, "MUTEX_UNLOCK", &turno_inicio);
            free(syscall); free(parametros);
            continue;
        }

        // -------- MEM_ALLOC --------
        /*
         * El proceso pide asignar un nuevo segmento.
         * Parámetros: "id_seg|tamanio".
         * El scheduler lo delega a KM, que puede requerir compactación.
         * Mientras KM procesa, el proceso queda fuera de EXEC.
         * Al terminar vuelve a READY.
         */
        if (strcmp(syscall, "MEM_ALLOC") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: MEM_ALLOC", pid_actual);
            uint32_t id_seg = 0, tam_seg = 0;
            if (parametros) {
                char** partes = string_split(parametros, "|");
                if (partes) {
                    if (partes[0]) id_seg  = (uint32_t)atoi(partes[0]);
                    if (partes[1]) tam_seg = (uint32_t)atoi(partes[1]);
                    for (int i = 0; partes[i]; i++) free(partes[i]);
                    free(partes);
                }
            }

            // Ojo: NO liberamos el registro de esta CPU en cpus_activas acá.
            // km_mem_alloc_scheduler necesita saber que este fd sigue "activo"
            // para excluirlo del desalojo por compactación (ver fd_caller ahí adentro).
            pthread_mutex_lock(&s->mutex_km);
            t_km_alloc_resultado res = km_mem_alloc_scheduler(s, fd, pid_actual, id_seg, tam_seg);
            pthread_mutex_unlock(&s->mutex_km);

            if (res == KM_ALLOC_OK) {
                // La v1.1 exige devolver el mismo proceso a esta misma CPU.
                scheduler_redespachar_mismo_pid(s, fd, pid_actual, "MEM_ALLOC", &turno_inicio);
            } else if (res == KM_ALLOC_SIN_MEMORIA) {
                /*
                 * No entra ni compactando: el proceso se bloquea esperando
                 * a que se libere memoria (igual que esperar un mutex), y
                 * el pedido queda anotado para reintentarse solo cuando KM
                 * avise que liberó algo (scheduler_intentar_completar_
                 * mem_allocs_pendientes). Antes esto no existía: KM
                 * contestaba PAQUETE igual que en un alloc exitoso, y el
                 * proceso seguía como si el segmento realmente existiera.
                 */
                log_info(logger, "## (%d) No hay memoria suficiente para el segmento %u, se bloquea",
                          pid_actual, id_seg);
                t_mem_alloc_pendiente* p = malloc(sizeof(t_mem_alloc_pendiente));
                p->pid = pid_actual; p->id_seg = id_seg; p->tam_seg = tam_seg;
                pthread_mutex_lock(&s->mutex_global);
                list_add(s->mem_allocs_pendientes, p);
                pthread_mutex_unlock(&s->mutex_global);

                scheduler_cpu_liberar(s, fd);
                scheduler_cambiar_estado(s, pid_actual, PROC_BLOCK);
                scheduler_iniciar_medicion_bloqueo(s, pid_actual);
                scheduler_enviar_desalojo(fd, pid_actual, "MEM_ALLOC_ESPERA");
                pid_actual = -1;
                scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
            }
            // KM_ALLOC_ERROR: fue por memoria corrupta (scheduler_bsod() ya
            // le mandó EXIT a todas las cpus y apagó el scheduler) u otro
            // problema de protocolo; no hay nada más que hacer acá.

            free(syscall); free(parametros);
            continue;
        }

        // -------- MEM_FREE --------
        /*
         * El proceso libera un segmento.
         * Parámetros: "id_seg".
         */
        if (strcmp(syscall, "MEM_FREE") == 0) {
            log_info(logger, "## (%d) - Solicitó syscall: MEM_FREE", pid_actual);
            uint32_t id_seg = 0;
            if (parametros) id_seg = (uint32_t)atoi(parametros);

            pthread_mutex_lock(&s->mutex_km);
            bool ok = km_mem_free_scheduler(s, pid_actual, id_seg);
            pthread_mutex_unlock(&s->mutex_km);

            if (ok) scheduler_redespachar_mismo_pid(s, fd, pid_actual, "MEM_FREE", &turno_inicio);

            free(syscall); free(parametros);
            continue;
        }

        // -------- Syscall desconocida --------
        log_warning(logger, "## (%d) Syscall desconocida: %s", pid_actual, syscall);
        scheduler_cpu_liberar(s, fd);
        scheduler_enviar_desalojo(fd, pid_actual, "DESALOJADO");
        pid_actual = -1;
        free(syscall); free(parametros);
        scheduler_replanificar_cpu(s, fd, &pid_actual, &turno_inicio);
    }

    if (pid_actual != -1) scheduler_cpu_liberar(s, fd);
    liberar_conexion(fd);
}

// ============================================================
// Entry point de conexión entrante
// ============================================================

void* atender_cliente_scheduler(void* args) {
    t_atender_cliente_scheduler_args* data = (t_atender_cliente_scheduler_args*) args;
    int fd                      = data->fd_cliente;
    t_scheduler_state* scheduler = data->scheduler;
    t_log* logger                = data->logger;
    free(data);

    int cod_op = recibir_operacion(fd);
    if (cod_op != HANDSHAKE) {
        log_error(logger, "Error de Handshake en Scheduler.");
        liberar_conexion(fd);
        return NULL;
    }

    char* id_modulo = recibir_mensaje(fd);
    if (!id_modulo) { liberar_conexion(fd); return NULL; }

    op_code respuesta = HANDSHAKE;
    send(fd, &respuesta, sizeof(op_code), 0);

    if (strncmp(id_modulo, "CPU", 3) == 0) {
        log_info(logger, "## CPU %s Conectada", id_modulo + 4);
        free(id_modulo);
        atender_cpu(fd, scheduler, logger);
        return NULL;
    }

    if (strcasecmp(id_modulo, "STDIN")  == 0 ||
        strcasecmp(id_modulo, "STDOUT") == 0 ||
        strcasecmp(id_modulo, "SLEEP")  == 0) {
        scheduler_registrar_io(scheduler, id_modulo, fd);
        free(id_modulo);
        return NULL;
    }

    log_info(logger, "## Modulo conectado al Scheduler: %s", id_modulo);
    free(id_modulo);
    liberar_conexion(fd);
    return NULL;
}
