#ifndef VALKEY_ZKHA_H
#define VALKEY_ZKHA_H

#include "server.h"

int zkhaValidateConfig(void);
int zkhaInit(void);
void zkhaCron(void);
void zkhaBeforeSleep(void);
void zkhaBeginShutdown(void);
void zkhaClientDisconnected(uint64_t client_id);
int zkhaHandleCommand(client *c, int is_write_command, int is_read_command);
int zkhaVerifyLocalWrite(client *c, int is_write_command);
int zkhaCommandForwardable(client *c);
sds zkhaAppendInfo(sds info);

#endif
