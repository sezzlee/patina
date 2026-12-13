import { createFormHook } from '@tanstack/react-form';
import {
  ChoiceField,
  NumberField,
  SubmitButton,
  SwitchField,
  TextAreaField,
  TextField,
} from './fields';
import { fieldContext, formContext } from './form-context';

export const { useAppForm } = createFormHook({
  fieldContext,
  formContext,
  fieldComponents: {
    TextField,
    TextAreaField,
    NumberField,
    ChoiceField,
    SwitchField,
  },
  formComponents: { SubmitButton },
});
