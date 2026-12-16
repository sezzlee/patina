import { pageSchema } from 'fumadocs-core/source/schema';
import { defineDocs } from 'fumadocs-mdx/macro';
import { z } from 'zod';

const faqItemSchema = z.object({
  question: z.string().min(1),
  answer: z.string().min(1),
});

export type FaqItem = z.infer<typeof faqItemSchema>;

export const docs = defineDocs({
  dir: 'content/docs',
  docs: {
    files: ['**/*.mdx'],
    schema: pageSchema.extend({
      faq: z.array(faqItemSchema).optional(),
    }),
    postprocess: { includeProcessedMarkdown: true },
  },
});

export const docsClient = docs.client();
