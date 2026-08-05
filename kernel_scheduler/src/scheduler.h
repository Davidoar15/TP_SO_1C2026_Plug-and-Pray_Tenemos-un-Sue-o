#ifndef KERNEL_SCHEDULER_H_
#define KERNEL_SCHEDULER_H_

#include <sys/time.h>
#include <strings.h>
#include <commons/collections/queue.h>
#include <commons/collections/list.h>
#include <commons/collections/dictionary.h>
#include <utils/io_protocol.h>
#include <utils/cpu_protocol.h>

typedef enum {
    ALGO_FIFO,
    ALGO_RR,
    ALGO_CMN
} t_planificacion_algo;

/**
 * @enum t_proc_estado
 * @brief Estados del proceso.
 */
typedef enum {
    PROC_NEW,
    PROC_READY,
    PROC_EXEC,
    PROC_BLOCK,
    PROC_SUSP_BLOCK,
    PROC_SUSP_READY,
    PROC_EXIT
} t_proc_estado;

/**
 * @struct t_pcb
 * @brief Bloque de control de proceso.
 *
 * prioridad: nivel de cola CMN (0 = mayor prioridad).
 *            En FIFO/RR siempre es 0.
 * prioridad_original: valor antes de herencia de prioridad por mutex.
 * bloqueado_desde: momento en que entró a BLOCK; se usa para decidir cuándo
 *                  pasa a SUSP.BLOCK por SUSPENSION_TIMEOUT.
 * suspendido_desde: momento en que entró a SUSP.BLOCK; se usa para decidir el
 *                   orden de des-suspensión entre procesos de igual prioridad
 *                   (se prioriza el que lleva más tiempo suspendido).
 */
typedef struct {
    int pid;
    char* path_instrucciones;
    t_proc_estado estado;
    int prioridad;
    int prioridad_original;
    struct timespec bloqueado_desde;
    struct timespec suspendido_desde;
} t_pcb;

/**
 * @struct t_cola_config
 * @brief Configuración de una cola de planificación (para CMN o FIFO/RR).
 *        Cada cola tiene su propio algoritmo y quantum.
 */
typedef struct {
    t_planificacion_algo algoritmo;
    int quantum_ms;
} t_cola_config;

/**
 * @struct t_mutex_kernel
 * @brief Recurso mutex administrado por el scheduler.
 */
typedef struct {
    char* nombre;
    int pid_duenio;
    t_queue* bloqueados;
} t_mutex_kernel;

/**
 * @struct t_io_job
 * @brief Trabajo de IO pendiente de ejecución.
 *
 * parametro_1 / parametro_2 para SLEEP: ms / unused.
 * parametro_1 / parametro_2 para STDIN/STDOUT: dir_logica / tamanio.
 */
typedef struct {
    int pid;
    t_io_tipo tipo_io;
    int parametro_1;
    int parametro_2;
    char* payload;
} t_io_job;

/**
 * @struct t_io_channel
 * @brief Interfaz de IO conectada al scheduler.
 */
typedef struct {
    char* nombre;
    int fd;
    t_queue* cola_jobs;
    pthread_mutex_t mutex_cola;
    pthread_cond_t cond_job;
    pthread_t hilo_worker;
    bool activo;
    struct t_scheduler_state* scheduler;
} t_io_channel;

/**
 * @struct t_cpu_activa
 * @brief Registro de un CPU que actualmente tiene un proceso en EXEC.
 *        Usado para desalojos por compactación y preemption entre colas CMN.
 */
typedef struct {
    int fd;
    int pid;
} t_cpu_activa;

/**
 * @struct t_scheduler_state
 * @brief Estado global del scheduler.
 *
 * colas:        array de N colas READY.  Para FIFO/RR N=1.  Para CMN N = num_colas.
 * configs_colas: algoritmo y quantum por cola.
 * num_colas:    cantidad de colas (1 para FIFO/RR, variable para CMN).
 * queue_preemption: si TRUE y CMN, un proceso de cola más prioritaria que el
 *               que está en EXEC provoca desalojo inmediato.
 * mutex_km:     serializa TODO acceso a fd_km (sends + reads).
 * mutex_cpus:   protege la lista cpus_activas.
 * cpus_activas: lista de t_cpu_activa*, necesaria para compactación/preemption.
 * suspendidos_ready: lista de PIDs (intptr_t) en estado SUSP.READY.
 * mutex_desuspension: serializa los intentos de des-suspensión (pueden
 *               dispararse desde varias notificaciones de KM casi a la vez).
 * mem_allocs_pendientes: t_mem_alloc_pendiente* de procesos bloqueados
 *               esperando que se libere memoria para un MEM_ALLOC que no
 *               entró ni compactando. Protegida por mutex_global.
 */
typedef struct t_scheduler_state {
    t_log* logger;
    int fd_km;

    t_queue**     colas;
    t_cola_config* configs_colas;
    int           num_colas;
    bool          queue_preemption;

    t_dictionary* procesos_por_pid;
    t_dictionary* mutexes_por_nombre;
    t_dictionary* canales_io_por_nombre;

    pthread_mutex_t mutex_global;
    pthread_cond_t  cv_ready;

    pthread_mutex_t mutex_km;
    pthread_mutex_t mutex_cpus;
    t_list*         cpus_activas;

    int             suspension_timeout_ms;
    t_list*         suspendidos_ready;
    pthread_mutex_t mutex_desuspension;

    t_list*         mem_allocs_pendientes;

    int  next_pid;
    bool activo;

    // Campos heredados para compatibilidad con lógica FIFO/RR simple
    t_planificacion_algo algoritmo;
    int rr_quantum_ms;
} t_scheduler_state;

/**
 * @brief Crea el estado global. configs_colas es un array de num_colas entradas.
 */
t_scheduler_state* scheduler_state_crear(t_log* logger, int fd_km,
                                          const char* path_proceso_inicial,
                                          int num_colas,
                                          const t_cola_config* configs_colas,
                                          bool queue_preemption,
                                          int suspension_timeout_ms);

/**
 * @brief Libera toda la memoria del scheduler.
 */
void scheduler_state_destruir(t_scheduler_state* scheduler);

/**
 * @brief Crea un proceso hijo y lo deja READY.
 */
int scheduler_crear_proceso(t_scheduler_state* scheduler,
                             const char* path_instrucciones,
                             int prioridad);

/**
 * @brief Registra una interfaz IO conectada.
 */
bool scheduler_registrar_io(t_scheduler_state* scheduler,
                              const char* nombre_io, int fd);

/**
 * @brief Encola un trabajo de IO.
 */
bool scheduler_enviar_trabajo_io(t_scheduler_state* scheduler,
                                  int pid,
                                  t_io_tipo tipo_io,
                                  int parametro_1,
                                  int parametro_2,
                                  const char* payload);

/**
 * @brief Registra un mutex (crea si no existe).
 */
void scheduler_mutex_create(t_scheduler_state* scheduler,
                             const char* nombre_mutex);

/**
 * @brief Intenta tomar un mutex.  Si está tomado, bloquea el proceso
 *        y aplica herencia de prioridad si corresponde.
 */
void scheduler_mutex_lock(t_scheduler_state* scheduler, int pid,
                           const char* nombre_mutex);

/**
 * @brief Libera un mutex y despierta al siguiente proceso bloqueado.
 */
void scheduler_mutex_unlock(t_scheduler_state* scheduler, int pid,
                              const char* nombre_mutex);

/**
 * @struct t_atender_cliente_scheduler_args
 */
typedef struct {
    int fd_cliente;
    t_log* logger;
    t_scheduler_state* scheduler;
} t_atender_cliente_scheduler_args;

/**
 * @brief Hilo que atiende una conexión entrante (CPU o IO).
 */
void* atender_cliente_scheduler(void* args);

/**
 * @struct t_atender_notif_km_args
 */
typedef struct {
    int fd_notif;
    t_log* logger;
    t_scheduler_state* scheduler;
} t_atender_notif_km_args;

/**
 * @brief Hilo que escucha la conexión dedicada a notificaciones asíncronas de
 *        Kernel Memory (KM_MEMORY_AVAILABLE / KM_MEMORY_CORRUPTED). Se usa un
 *        socket aparte del de pedido/respuesta para que un aviso espontáneo no
 *        se confunda con la respuesta de un pedido en curso.
 */
void* atender_notificaciones_km(void* args);

#endif /* KERNEL_SCHEDULER_H_ */
