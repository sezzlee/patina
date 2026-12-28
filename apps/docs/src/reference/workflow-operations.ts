export const workflows = {
  slug: 'workflows',
  title: {
    en: 'Workflows',
    tr: "Workflow'lar",
  },
  operations: {
    submitWorkflow: {
      en: {
        title: 'Start a workflow',
        description:
          'Submits a workflow definition with its input, limits and deadline. Returns 202 when the workflow is accepted or an earlier submission with the same idempotency key is replayed.',
      },
      tr: {
        title: "Workflow'u başlat",
        description:
          'Workflow tanımını girdisi, sınırları ve son süresiyle gönderir. Workflow kabul edilirse ya da aynı idempotency key ile önceki istek yinelenirse 202 döner.',
      },
    },
    getWorkflowByIdempotencyKey: {
      en: {
        title: 'Find a workflow by idempotency key',
        description:
          'Returns the workflow submitted with the given idempotency key, so a client can recover after losing the submit response.',
      },
      tr: {
        title: "Idempotency key ile workflow'u bul",
        description:
          "Verilen idempotency key ile gönderilen workflow'u döndürür. İstemci gönderim yanıtını kaybettiğinde bununla devam eder.",
      },
    },
    getWorkflow: {
      en: {
        title: 'Get a workflow',
        description:
          'Returns the workflow status, its result or failure, invocation counts and usage.',
      },
      tr: {
        title: "Workflow'u getir",
        description:
          "Workflow'un durumunu, sonucunu ya da hatasını, çağrı sayılarını ve kullanımını döndürür.",
      },
    },
    getWorkflowGatewayGrant: {
      en: {
        title: 'Get a workflow gateway grant',
        description:
          'Returns the registration, product fence and grant generation for a standalone workflow. Only the submitting actor can read them.',
      },
      tr: {
        title: 'İş akışının gateway yetkisini al',
        description:
          'Doğrudan başlatılan iş akışının kayıt sürümünü, ürün sayacını ve yetki sürümünü döndürür. Yalnızca iş akışını başlatan aktör okuyabilir.',
      },
    },
    rotateWorkflowGatewayGrant: {
      en: {
        title: 'Renew a workflow gateway grant',
        description:
          'Renews the standalone root and every step that inherits its grant. Supply a fresh token and keep or raise the product fence. A stale version returns 409. Pending consent is revoked.',
      },
      tr: {
        title: 'İş akışının gateway yetkisini yenile',
        description:
          'Doğrudan başlatılan iş akışının ve ondan yetki alan tüm adımların belirtecini yeniler. Yeni bir belirteç gönderin ve ürün sayacını düşürmeyin. Eski sürüm 409 döndürür. Bekleyen onaylar geçersiz olur.',
      },
    },
    listWorkflowEvents: {
      en: {
        title: 'List workflow events',
        description:
          'Returns workflow events in sequence order. Pass the last sequence you saw as after to read only newer events.',
      },
      tr: {
        title: 'Workflow olaylarını listele',
        description:
          'Workflow olaylarını sıra numarasına göre döndürür. Yalnızca yeni olayları okumak için gördüğünüz son sıra numarasını after ile verin.',
      },
    },
    listWorkflowInvocations: {
      en: {
        title: 'List workflow invocations',
        description:
          'Returns the agent runs and steps the workflow started, in the order they were started.',
      },
      tr: {
        title: 'Workflow çağrılarını listele',
        description:
          "Workflow'un başlattığı agent run'larını ve adımları başlatılma sırasıyla döndürür.",
      },
    },
    cancelWorkflow: {
      en: {
        title: 'Cancel a workflow',
        description:
          'Requests cancellation; running invocations stop. Returns the workflow, also when it had already finished.',
      },
      tr: {
        title: "Workflow'u iptal et",
        description:
          "İptal ister; süren çağrılar durur. Workflow zaten bitmiş olsa da workflow'u döndürür.",
      },
    },
    deleteWorkflow: {
      en: {
        title: 'Delete a workflow',
        description:
          'Deletes a finished workflow and its records. Returns 409 while the workflow is still running.',
      },
      tr: {
        title: "Workflow'u sil",
        description:
          "Bitmiş bir workflow'u ve kayıtlarını siler. Workflow sürerken 409 döner.",
      },
    },
  },
};
