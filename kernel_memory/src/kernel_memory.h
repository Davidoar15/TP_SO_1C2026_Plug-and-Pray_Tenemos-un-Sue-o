#ifndef KERNEL_MEMORY_H_
#define KERNEL_MEMORY_H_

#include <commons/collections/dictionary.h>
#include <commons/collections/list.h>
#include <commons/collections/queue.h>
#include <utils/cpu_protocol.h>
#include <poll.h>
#include <arpa/inet.h>
#include <netinet/in.h>

typedef struct {
    uint32_t id_segmento;
    uint32_t base;
    uint32_t limite;
    int      pid;
} t_km_segmento;

// Un segmento suspendido: cuántos bytes tenía realmente (el último bloque de
// SWAP puede llevar padding) y en qué bloques de SWAP quedó guardado, en orden.
typedef struct {
    uint32_t tamanio;
    t_list*  bloques; // de int* (número de bloque)
} t_km_segmento_suspendido;

typedef struct {
    int               pid;
    t_list*           instrucciones;
    t_km_context_body registros;
    t_dictionary*     segmentos;
    bool              suspendido;
    t_dictionary*     segmentos_suspendidos; // seg_id (string) -> t_km_segmento_suspendido*
} t_km_proceso;

/*
 * Un único hilo (atender_stick) es dueño exclusivo de fd: todo pedido de
 * lectura/escritura, venga de donde venga (compactación, STDIN/STDOUT vía
 * Scheduler, suspensión/des-suspensión), se encola acá en vez de tocar el
 * socket directamente. Así se evita que dos operaciones concurrentes
 * entremezclen bytes en el mismo fd, y la desconexión se detecta desde el
 * mismo hilo que lee/escribe, sin ambigüedad.
 */
typedef struct {
    int      fd;
    uint32_t base_global;
    uint32_t tamanio;
    uint32_t puerto;
    char     ip[46];

    t_queue*        trabajos;
    pthread_mutex_t mutex_trabajos;
    pthread_cond_t  cond_trabajo;
    bool            conectado;
} t_km_stick;

/*
 * Igual que t_km_stick: un único hilo (atender_swap) es dueño exclusivo del
 * fd, y toda lectura/escritura de bloque se encola. bloques_ocupados se
 * protege con t_km_state->mutex (mismo lock que protege segmentos/sticks).
 */
typedef struct {
    int      fd;
    uint32_t block_size;
    uint32_t total_size;
    uint32_t num_bloques;
    bool*    bloques_ocupados;

    t_queue*        trabajos;
    pthread_mutex_t mutex_trabajos;
    pthread_cond_t  cond_trabajo;
    bool            conectado;
} t_km_swap;

typedef struct {
    t_dictionary*    procesos_por_pid;
    t_list*          segmentos_globales;
    t_list*          sticks;
    t_km_swap*       swap; // NULL hasta que el módulo SWAP se conecta
    uint32_t         memoria_total;
    uint32_t         segment_max_size;
    int              fd_scheduler;
    // Conexión separada, exclusiva para push KM->Scheduler (KM_MEMORY_AVAILABLE /
    // KM_MEMORY_CORRUPTED). fd_scheduler se usa pedido/respuesta síncrono; si
    // estas notificaciones viajaran por ahí, un push asíncrono podría colarse
    // como respuesta de un pedido no relacionado y corromper el protocolo.
    int              fd_scheduler_notif;
    pthread_mutex_t  mutex_scheduler;
    char*            scripts_basepath;
    char*            allocation_strategy;
    int              compaction_delay_ms;
    int              instruction_delay_ms;
    pthread_mutex_t  mutex;
    t_log*           logger;
} t_km_state;

typedef struct {
    int         fd_cliente;
    t_log*      logger;
    t_km_state* state;
} t_km_args;

typedef enum {
    KM_RESULTADO_OK,
    KM_RESULTADO_NECESITA_COMPACTAR,
    KM_RESULTADO_SIN_MEMORIA,
    KM_RESULTADO_ERROR
} km_resultado;

t_km_state* km_state_crear(t_log* logger, const char* scripts_basepath,
                            const char* allocation_strategy,
                            int compaction_delay_ms, int instruction_delay_ms,
                            uint32_t segment_max_size);
void        km_state_destruir(t_km_state* state);

bool        km_crear_proceso(t_km_state* state, int pid, const char* path_relativo);
void        km_finalizar_proceso(t_km_state* state, int pid);
char*       km_obtener_instruccion(t_km_state* state, int pid, uint32_t pc);

t_km_stick* km_agregar_stick(t_km_state* state, int fd, uint32_t tamanio,
                              const char* ip, uint32_t puerto);
void        km_notificar_memoria_disponible(t_km_state* state);
void        km_notificar_memoria_corrupta(t_km_state* state);

km_resultado km_crear_segmento(t_km_state* state, int pid, uint32_t id_seg, uint32_t tamanio);
void         km_eliminar_segmento(t_km_state* state, int pid, uint32_t id_seg);
void         km_compactar(t_km_state* state);

bool km_leer_fisico(t_km_state* state, int pid, uint32_t dir_fisica, uint32_t tamanio, uint8_t* buffer);
bool km_escribir_fisico(t_km_state* state, int pid, uint32_t dir_fisica, uint32_t tamanio, const uint8_t* buffer);
bool km_leer_logico(t_km_state* state, int pid, uint32_t dir_logica, uint32_t tamanio, uint8_t* buffer);
bool km_escribir_logico(t_km_state* state, int pid, uint32_t dir_logica, uint32_t tamanio, const uint8_t* buffer);

void km_conectar_swap(t_km_state* state, int fd, uint32_t block_size, uint32_t total_size);

/**
 * @brief Mueve todos los segmentos del proceso a bloques de SWAP y libera su
 *        memoria principal. Devuelve false (sin tocar nada) si no hay
 *        suficientes bloques de SWAP libres.
 */
bool km_suspender_proceso(t_km_state* state, int pid);

/**
 * @brief Intenta recrear TODOS los segmentos de un proceso suspendido sin
 *        disparar una compactación. Devuelve false (sin tocar nada) si no
 *        entran todos ahora mismo; en ese caso el proceso sigue suspendido.
 */
bool km_desuspender_proceso(t_km_state* state, int pid);

void* atender_cliente_memory(void* args);

#endif /* KERNEL_MEMORY_H_ */
