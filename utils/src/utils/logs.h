#ifndef LOGS_H_
#define LOGS_H_

#include <commons/string.h>
#include <stdio.h>
#include <stdlib.h>
#include <dirent.h>
#include <errno.h>
#include <sys/stat.h>
#include <time.h>
#include <string.h>

/**
 * Devuelve timestamp con formato YYYY-MM-DD_HH:MM:SS.
 */
char* generar_timestamp_log(void);

/**
 * Renombra logs previos de la misma instancia con prefijo old_.
 */
void archivar_logs_previos_de_instancia(const char* prefijo_instancia);

/**
 * Crea la ruta final del log: logs/<prefijo_instancia>_<timestamp>.log.
 * Antes de crearlo, archiva logs viejos de esa misma instancia con prefijo old_.
 */
char* crear_ruta_log_instancia(const char* prefijo_instancia);

#endif /* LOGS_H_ */
