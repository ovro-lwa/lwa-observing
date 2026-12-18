import os
import pytest
import os.path
import tempfile
from astropy import units as u
from observing import makesdf, parsesdf, classes


def test_make_obs_block_tiptilt_true():
    text = makesdf.make_obs_block(
        1, '2024-02-08T17:18:19', 10000, ra=0.0, dec=90.0, obj_name='NCP',
        integration_time=100, obs_mode=classes.EphemModes('TRK_RADEC'), tiptilt=True)
    assert 'OBS_APPLY_TIPTILT True' in text


def test_make_obs_block_tiptilt_absent_by_default():
    text = makesdf.make_obs_block(
        1, '2024-02-08T17:18:19', 10000, ra=0.0, dec=90.0, obj_name='NCP',
        integration_time=100, obs_mode=classes.EphemModes('TRK_RADEC'))
    assert 'OBS_APPLY_TIPTILT' not in text


def test_make():
    outname = tempfile.mktemp(suffix='.sdf')
    makesdf.create(outname,
                   sess_id = 1,
                   sess_mode = 'VOLT',
                   beam_num = 1,
                   pi_name = 'jdowell',
                   n_obs = 1,
                   obs_start = '2024-2-8T17:18:19',
                   obs_dur = 10000,
                   ra = 0.0,
                   dec = 90.0,
                   obj_name = 'NCP',
                   confirm_cal = False)

    try:
        os.unlink(outname)
    except OSError:
        pass


def test_make_and_read():
    outname = tempfile.mktemp(suffix='.sdf')
    makesdf.create(outname,
                   sess_id = 1,
                   sess_mode = 'VOLT',
                   beam_num = 1,
                   pi_name = 'jdowell',
                   n_obs = 1,
                   obs_start = '2024-2-8T17:18:19',
                   obs_dur = 10000,
                   ra = 0.0,
                   dec = 90.0,
                   obj_name = 'NCP',
                   confirm_cal = False)
    
    d = parsesdf.sdf_to_dict(outname)
    assert isinstance(d, dict)

    session, obs_list = parsesdf.make_obs_list(d)
    df = parsesdf.volt_beam_obs(obs_list, session)

    try:
        os.unlink(outname)
    except OSError:
        pass


NIGHT_START = '2024-02-08T10:00:00'  # 02:00 PST
DAY_START = '2024-02-08T20:00:00'  # 12:00 PST


def test_cal_dir_for_time():
    assert makesdf.cal_dir_for_time(NIGHT_START)[:2] == (os.path.join(makesdf.CALTABLE_ROOT, 'latest_night'), 'night')
    assert makesdf.cal_dir_for_time(DAY_START)[:2] == (os.path.join(makesdf.CALTABLE_ROOT, 'latest_day'), 'day')


@pytest.mark.parametrize('offset, label', [(2.5, 'day'), (-0.5, 'night')])
def test_cal_dir_threshold_is_shared(monkeypatch, offset, label):
    from observing.daynight import SUN_ALT_THRESHOLD_DEG
    assert makesdf.SUN_ALT_THRESHOLD.to_value(u.deg) == SUN_ALT_THRESHOLD_DEG
    monkeypatch.setattr(makesdf, 'sun_altitude', lambda t: (SUN_ALT_THRESHOLD_DEG + offset) * u.deg)
    assert makesdf.cal_dir_for_time(DAY_START)[1] == label


def _create_volt(outname, **kwargs):
    makesdf.create(outname, sess_id=1, sess_mode='VOLT', beam_num=1, pi_id=1, pi_name='jdowell', n_obs=1,
                   obs_dur=10000, ra=0.0, dec=90.0, obj_name='NCP', **kwargs)
    with open(outname) as f:
        return f.read()


@pytest.fixture
def calroot(tmp_path, monkeypatch):
    for name in ('latest_day', 'latest_night'):
        (tmp_path / name).mkdir()
    monkeypatch.setattr(makesdf, 'CALTABLE_ROOT', str(tmp_path))
    return tmp_path


@pytest.mark.parametrize('start, label', [(NIGHT_START, 'night'), (DAY_START, 'day')])
def test_default_cal_dir_confirmed(calroot, tmp_path, monkeypatch, start, label):
    monkeypatch.setattr('builtins.input', lambda prompt='': '')
    text = _create_volt(str(tmp_path / 'test.sdf'), obs_start=start)
    assert f"CAL_DIR          {calroot / f'latest_{label}'}\n" in text


def test_default_cal_dir_rejected(calroot, tmp_path, monkeypatch):
    other = tmp_path / 'other'
    other.mkdir()
    answers = iter(['n', str(other)])
    monkeypatch.setattr('builtins.input', lambda prompt='': next(answers))
    text = _create_volt(str(tmp_path / 'test.sdf'), obs_start=NIGHT_START)
    assert f"CAL_DIR          {other}\n" in text


def test_default_cal_dir_no_confirm(calroot, tmp_path, monkeypatch):
    def fail(prompt=''):
        raise AssertionError('should not prompt')
    monkeypatch.setattr('builtins.input', fail)
    text = _create_volt(str(tmp_path / 'test.sdf'), obs_start=NIGHT_START, confirm_cal=False)
    assert f"CAL_DIR          {calroot / 'latest_night'}\n" in text


def test_explicit_cal_dir_no_prompt(tmp_path, monkeypatch):
    def fail(prompt=''):
        raise AssertionError('should not prompt')
    monkeypatch.setattr('builtins.input', fail)
    text = _create_volt(str(tmp_path / 'test.sdf'), obs_start=NIGHT_START, cal_dir=str(tmp_path))
    assert f"CAL_DIR          {tmp_path}\n" in text
