#ifndef VALKEY_ZK_ADAPTER_H
#define VALKEY_ZK_ADAPTER_H

int zkhaAdapterStart(int election_eligible);
void zkhaAdapterSetElectionEligible(int election_eligible);
void zkhaAdapterResetElectionRegistration(void);
int zkhaAdapterRegistrationResetPending(void);
void zkhaAdapterShutdown(void);

#endif
