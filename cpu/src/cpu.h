#ifndef CPU_H_
#define CPU_H_

#include <utils/cpu_protocol.h>
#include <commons/collections/list.h>

/**
 * @struct t_registros_cpu
 * @brief Registros de la CPU usados por el ciclo de instrucción.
 */
typedef struct {
    uint8_t ax;
    uint8_t bx;
    uint8_t cx;
    uint8_t dx;

    uint32_t eax;
    uint32_t ebx;
    uint32_t ecx;
    uint32_t edx;

    uint32_t si;
    uint32_t di;
    uint32_t pc;
} t_registros_cpu;

/**
 * @struct t_cpu_contexto
 * @brief Contexto de ejecución actual de la CPU para un proceso dado.
 */
typedef struct {
    int pid;
    t_registros_cpu registros;
    bool activo;
} t_cpu_contexto;

/**
 * @struct t_cpu_stick_conn
 * @brief Conexión (perezosa) de la CPU a un Memory Stick concreto.
 *        base_global/tamanio delimitan qué rango de direcciones físicas atiende;
 *        fd es -1 hasta que efectivamente se necesita leer/escribir ahí.
 */
typedef struct {
    uint32_t base_global;
    uint32_t tamanio;
    uint32_t puerto;
    char     ip[46];
    int      fd;
} t_cpu_stick_conn;

/**
 * @struct t_cpu_runtime
 * @brief Estructura principal de ejecución de la CPU.
 */
typedef struct {
    t_modulo_config* modulo;

    char* id_cpu;

    int fd_kernel_memory;
    int fd_kernel_scheduler;

    t_cpu_contexto contexto_actual;
    bool syscall_enviada;

    t_km_segment_descriptor* segmentos;
    uint32_t                 n_segmentos;
    uint32_t                 segment_max_size;

    // Memory Sticks conocidos (se completa/actualiza bajo demanda vía KM_GET_STICKS)
    t_list* sticks;
} t_cpu_runtime;

/**
 * @brief Inicializa el runtime de la CPU.
 */
t_cpu_runtime* cpu_crear(t_modulo_config* modulo, char* id_cpu);

/**
 * @brief Libera todos los recursos del runtime de la CPU.
 */
void cpu_destruir(t_cpu_runtime* cpu);

/**
 * @brief Lee el próximo despacho del scheduler.
 *
 * @return true si se recibió un despacho válido.
 */
bool cpu_esperar_despacho(t_cpu_runtime* cpu, int* pid);

/**
 * @brief Ejecuta el ciclo completo de instrucción para un proceso.
 *
 * @return true si el proceso terminó normalmente o fue desalojado de forma controlada.
 */
bool cpu_ejecutar_proceso(t_cpu_runtime* cpu, int pid);

/**
 * @brief Chequea si el scheduler envió una interrupción.
 *
 * @return true si se recibió una interrupción válida.
 */
bool cpu_checkear_interrupcion(t_cpu_runtime* cpu, char** motivo);

/**
 * @brief Obtiene una instrucción desde Kernel Memory.
 *
 * @return instrucción recibida o NULL en error.
 */
char* cpu_obtener_instruccion(t_cpu_runtime* cpu, int pid, uint32_t pc);

/**
 * @brief Envía una syscall al scheduler.
 */
bool cpu_enviar_syscall(
    t_cpu_runtime* cpu,
    int pid,
    const char* syscall,
    const char* parametros
);

/**
 * @brief Convierte una instrucción textual en una ejecución concreta.
 */
bool cpu_ejecutar_instruccion(t_cpu_runtime* cpu, int pid, char* instruccion);

/**
 * @brief Lee tamanio bytes desde dir_fisica conectándose directo al/los Memory Stick(s)
 *        que correspondan (puede abarcar más de uno).
 */
bool cpu_leer_fisico(t_cpu_runtime* cpu, int pid, uint32_t dir_fisica, uint32_t tamanio, uint8_t* buffer);

/**
 * @brief Escribe tamanio bytes en dir_fisica conectándose directo al/los Memory Stick(s)
 *        que correspondan (puede abarcar más de uno).
 */
bool cpu_escribir_fisico(t_cpu_runtime* cpu, int pid, uint32_t dir_fisica, uint32_t tamanio, const uint8_t* buffer);

/**
 * @brief Devuelve true si el nombre corresponde a un registro válido.
 */
bool cpu_es_registro_valido(const char* nombre);

/**
 * @brief Obtiene el valor entero de un registro, interpretando el tamaño correcto.
 */
uint32_t cpu_obtener_valor_registro(t_registros_cpu* registro, const char* nombre);

/**
 * @brief Asigna un valor entero a un registro, interpretando el tamaño correcto.
 */
void cpu_asignar_valor_registro(t_registros_cpu* registro, const char* nombre, uint32_t valor);

#endif /* CPU_H_ */
